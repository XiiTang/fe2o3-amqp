//! Implements AMQP1.0 Session

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, OnceLock},
};

use fe2o3_amqp_types::{
    definitions::{
        self, DeliveryNumber, DeliveryTag, Fields, Handle, Role, SequenceNo, TransferNumber,
    },
    performatives::{Attach, Begin, Detach, Disposition, End, Flow, Transfer},
    primitives::{Symbol, Uint},
    states::SessionState,
};
use slab::Slab;
use tokio::{
    sync::{
        mpsc::{self},
        oneshot::{self, error::TryRecvError},
    },
    task::JoinHandle,
};

use crate::{
    connection::ConnectionStopReason,
    control::SessionControl,
    endpoint::{
        self, AttachmentId, IncomingChannel, InputHandle, LinkFlow, OutgoingChannel,
        OutputAttachment, OutputHandle,
    },
    link::{LinkFrame, LinkRelay, LinkRelayError, RouteChange, SessionStopReason},
    util::Constant,
    Payload,
};

cfg_transaction! {
    use fe2o3_amqp_types::{messaging::Accepted, transaction::TransactionError};

    use crate::{
        endpoint::{HandleDeclare, HandleDischarge},
        transaction::AllocTxnIdError,
    };
}

pub(crate) mod engine;
pub(crate) mod frame;
pub(crate) mod receive_window;
pub(crate) mod transfer_queue;

pub mod error;
use error::{
    connection_stop_reason_or_closed, AllocLinkError, SessionInnerError, SessionStateError,
};
pub use error::{BeginError, Error, TryEndError};

mod builder;
pub use builder::*;

use self::frame::{SessionFrame, SessionFrameBody, SessionOutgoingItem};

/// Default incoming_window and outgoing_window
pub const DEFAULT_WINDOW: Uint = 5000;

/// A handle to the [`Session`] event loop
///
/// Dropping the handle will also stop the [`Session`] event loop
///
/// # Generic Parameters
///
/// - `R`: The type of the listener for the link. This will be `()` on the client side.
#[allow(dead_code)]
pub struct SessionHandle<R> {
    /// This value should only be changed in the `on_end` method
    pub(crate) is_ended: bool,
    pub(crate) engine_joined: bool,
    pub(crate) control: mpsc::Sender<SessionControl>,
    pub(crate) engine_handle: JoinHandle<()>,
    pub(crate) outcome: crate::util::engine_outcome::EngineOutcome<Error>,

    // outgoing for Link
    pub(crate) outgoing: crate::session::transfer_queue::Sender,
    /// Why the session (or its connection) stopped, shared with the links
    pub(crate) session_stop_reason: Arc<OnceLock<SessionStopReason>>,
    /// The negotiated max frame size (encoder max frame length), shared from
    /// the connection and with the links
    pub(crate) max_frame_size: usize,
    pub(crate) link_listener: R,
}

impl<R> std::fmt::Debug for SessionHandle<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHandle").finish()
    }
}

impl<R> Drop for SessionHandle<R> {
    fn drop(&mut self) {
        if self.is_ended {
            return;
        }
        if let Err(_error) = self.control.try_send(SessionControl::End(None)) {
            #[cfg(any(feature = "log", feature = "tracing"))]
            {
                let reason = match &_error {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => "control channel is full",
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                        "control channel is closed"
                    }
                };
                #[cfg(feature = "tracing")]
                tracing::warn!(reason, "Failed to enqueue End frame on session drop");
                #[cfg(feature = "log")]
                log::warn!("Failed to enqueue End frame on session drop: {reason}");
            }
        }
    }
}

impl<R> SessionHandle<R> {
    /// Stop the local engine and join its task, without sending protocol cleanup.
    /// Returns a natural protocol end that won before the stop, or the task failure.
    /// An owner-requested stop returns `Ok`. Repeated calls after observation return `Ok`.
    /// The owner must separately stop its transport/children.
    pub async fn stop_and_join(&mut self) -> Result<(), Error> {
        self.is_ended = true;
        self.outcome
            .stop_and_join(&mut self.engine_handle, &mut self.engine_joined, || {
                let _ = self.session_stop_reason.set(SessionStopReason::Stopped);
            })
            .await
    }

    /// The shared stop reason cell, used by links to observe why the session stopped
    pub(crate) fn session_stop_reason(&self) -> &Arc<OnceLock<SessionStopReason>> {
        &self.session_stop_reason
    }

    /// The negotiated max frame size (encoder max frame length) of the
    /// session's connection, used by links to split transfers and attach
    /// frames
    pub(crate) fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }

    /// Checks if the underlying event loop has stopped
    pub fn is_ended(&self) -> bool {
        match self.is_ended {
            true => true,
            false => self.control.is_closed(),
        }
    }

    /// Tries to end the session
    ///
    /// # Returns
    ///
    /// - `Ok(Ok(()))` if the session has ended successfully
    /// - `Ok(Err(_))` if an error occurred during the session ending on either side
    /// - `Err(TryEndError::AlreadyEnded)` if the session has already ended
    /// - `Err(TryEndError::RemoteEndNotReceived)` if the remote end has not been received yet
    pub fn try_end(&mut self) -> Result<Result<(), Error>, TryEndError> {
        if self.is_ended {
            return Err(TryEndError::AlreadyEnded);
        }

        let _ = self.control.try_send(SessionControl::End(None));
        match self.outcome.try_recv() {
            Ok(res) => {
                self.is_ended = true;
                Ok(res)
            }
            Err(TryRecvError::Empty) => Err(TryEndError::RemoteEndNotReceived),
            Err(TryRecvError::Closed) => {
                self.is_ended = true;
                Ok(Err(Error::IllegalState))
            }
        }
    }

    cfg_not_wasm32! {
        /// End the session
        ///
        /// If the connection stopped before the session, the session ends with it and
        /// this method returns `Ok`; connection-level errors are reported through the
        /// [`ConnectionHandle`](crate::connection::ConnectionHandle).
        ///
        /// An `Error::IllegalState` will be returned if called after any of [`end`](#method.end),
        /// [`end_with_error`](#method.end_with_error), [`on_end`](#on_end) has beend executed. This
        /// will cause the JoinHandle to be polled after completion, which causes a panic.
        ///
        /// # wasm32 support
        ///
        /// This method is not supported on wasm32 targets, please use `drop()` instead.
        pub async fn end(&mut self) -> Result<(), Error> {
            // If sending is unsuccessful, the `SessionEngine` event loop is
            // already dropped, this should be reflected by `JoinError` then.
            let _ = self.control.send(SessionControl::End(None)).await;
            self.on_end().await
        }

        /// Alias for [`end`](#method.end)
        ///
        /// # wasm32 support
        ///
        /// This method is not supported on wasm32 targets, please use `drop()` instead.
        pub async fn close(&mut self) -> Result<(), Error> {
            self.end().await
        }

        /// End the session with an error
        ///
        /// An `Error::IllegalState` will be returned if called after any of [`end`](#method.end),
        /// [`end_with_error`](#method.end_with_error), [`on_end`](#on_end) has beend executed.
        /// This will cause the JoinHandle to be polled after completion, which causes a panic.
        ///
        /// # wasm32 support
        ///
        /// This method is not supported on wasm32 targets, please use `drop()` instead.
        pub async fn end_with_error(
            &mut self,
            error: impl Into<definitions::Error>,
        ) -> Result<(), Error> {
            // If sending is unsuccessful, the `SessionEngine` event loop is
            // already dropped, this should be reflected by `JoinError` then.
            let _ = self
                .control
                .send(SessionControl::End(Some(error.into())))
                .await;
            self.on_end().await
        }
    }

    /// Returns when the underlying event loop has stopped
    ///
    /// An `Error::IllegalState` will be returned if called after any of [`end`](#method.end),
    /// [`end_with_error`](#method.end_with_error), [`on_end`](#on_end) has beend executed. This
    /// will cause the JoinHandle to be polled after completion, which causes a panic.
    pub async fn on_end(&mut self) -> Result<(), Error> {
        if self.is_ended {
            return Err(Error::IllegalState);
        }

        match self.outcome.recv().await {
            Ok(res) => {
                self.is_ended = true;
                res
            }
            Err(_) => {
                self.is_ended = true;
                Err(Error::IllegalState)
            }
        }
    }
}

/// Size the link inbox for every transfer promised by the session, plus the
/// attach/detach control frames. Tokio allocates queue blocks only as used.
pub(crate) async fn link_incoming_capacity(
    control: &mpsc::Sender<SessionControl>,
    minimum: usize,
    reason: &OnceLock<SessionStopReason>,
) -> Result<usize, AllocLinkError> {
    let (tx, rx) = oneshot::channel();
    let stopped = || {
        AllocLinkError::SessionStopped(reason.get().cloned().unwrap_or(SessionStopReason::Ended))
    };
    control
        .send(SessionControl::GetIncomingWindow(tx))
        .await
        .map_err(|_| stopped())?;
    let window = rx.await.map_err(|_| stopped())?;
    // Attach and Detach arrive outside the window. So does a drain report,
    // of which the queue holds one before the Transfers and one after each.
    (window as usize)
        .checked_mul(2)
        .and_then(|n| n.checked_add(3))
        .map(|n| n.max(minimum))
        .filter(|n| *n <= tokio::sync::Semaphore::MAX_PERMITS)
        .ok_or(AllocLinkError::NativeBufferTooLarge)
}

/// # Cancel safety
///
/// It internally `.await` on a send on `tokio::mpsc::Sender` and on a `oneshot::Receiver`.
/// This should be cancel safe
pub(crate) async fn allocate_link(
    control: &mpsc::Sender<SessionControl>,
    link_name: String,
    link_relay: LinkRelay<()>,
    session_stop_reason: &Arc<OnceLock<SessionStopReason>>,
) -> Result<OutputAttachment, AllocLinkError> {
    let sink =
        crate::completion::CompletionSink::<Result<u32, AllocLinkError>>::current().map(|sink| {
            sink.map_input(|result: Result<OutputAttachment, AllocLinkError>| {
                result.map(|attachment| attachment.handle.0)
            })
        });
    let (responder, resp_rx) = crate::completion::channel_with(sink);

    let reason = || match session_stop_reason.get() {
        Some(reason) => reason.clone(),
        None => {
            // The session engine should always record a stop reason before its
            // channels close; an unset cell here is a defensive fallback.
            #[cfg(feature = "tracing")]
            tracing::warn!(
                "allocate_link: session stop reason not recorded; reporting SessionStopped(Ended)"
            );
            #[cfg(feature = "log")]
            log::warn!(
                "allocate_link: session stop reason not recorded; reporting SessionStopped(Ended)"
            );
            SessionStopReason::Ended
        }
    };

    control
        .send(SessionControl::AllocateLink {
            link_name,
            link_relay,
            responder,
        })
        .await // cancel safe
        // The `SendError` could only happen when the receiving half is
        // dropped, meaning the `SessionEngine::event_loop` has stopped.
        // This would also mean the `Session` is Unmapped, and thus it
        // may be treated as illegal state
        .map_err(|_| AllocLinkError::SessionStopped(reason()))?;
    resp_rx
        .await // FIXME: Is oneshot channel cancel safe?
        // The error could only occur when the sending half is dropped,
        // indicating the `SessionEngine::even_loop` has stopped or
        // unmapped. Thus it could be considered as illegal state
        .map_err(|_| AllocLinkError::SessionStopped(reason()))?
}

/// A synchronous observer of a native fact, called before the engine's
/// reply or cleanup work. It must not block, wait or call native code.
pub(crate) struct Reporter<E: ?Sized>(pub(crate) Arc<dyn Fn(&E) + Send + Sync>);
impl<E: ?Sized> Clone for Reporter<E> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<E: ?Sized> std::fmt::Debug for Reporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reporter")
    }
}
pub(crate) type CapacityReporter = Reporter<crate::link::UnsettledCapacityExceeded>;
/// The Session engine's accepted End result or its first native failure.
pub(crate) type ResultReporter = Reporter<Result<(), SessionInnerError>>;
/// The callback [`Builder::result_reporter`](builder::Builder::result_reporter) takes.
pub type ResultReport = Arc<dyn Fn(&Result<(), SessionInnerError>) + Send + Sync>;

/// AMQP1.0 Session
///
/// # Begin a new Session with default configuration
///
/// ```rust,ignore
/// use fe2o3_amqp::Session;
///
/// let session = Session::begin(&mut connection).await.unwrap();
/// ```
///
/// ## Default configuration
///
/// | Field | Default Value |
/// |-------|---------------|
/// |`next_outgoing_id`| 0 |
/// |`incoming_window`| [`DEFAULT_WINDOW`] |
/// |`outgoing_window`| [`DEFAULT_WINDOW`] |
/// |`handle_max`| `u32::MAX` |
/// |`offered_capabilities` | `None` |
/// |`desired_capabilities`| `None` |
/// |`Properties`| `None` |
///
/// # Customize configuration with [`Builder`]
///
/// The builder should be used if the user would like to customize the configuration
/// for the session.
///
/// ```rust, ignore
/// let session = Session::builder()
///     .handle_max(128)
///     .begin(&mut connection)
///     .await.unwrap();
/// ```
///
#[derive(Debug)]
pub struct Session {
    pub(crate) outgoing_channel: OutgoingChannel,
    pub(crate) unsettled_capacity_reporter: Option<CapacityReporter>,
    pub(crate) result_reporter: Option<ResultReporter>,

    /// Why this session (or its connection) stopped, shared with the links
    /// and the session handle
    pub(crate) session_stop_reason: Arc<OnceLock<SessionStopReason>>,

    /// Why the connection stopped, shared with the connection engine and the
    /// connection handle
    pub(crate) connection_stop_reason: Arc<OnceLock<ConnectionStopReason>>,

    // local amqp states
    pub(crate) local_state: SessionState,
    pub(crate) initial_outgoing_id: Constant<TransferNumber>,
    pub(crate) next_outgoing_id: TransferNumber,
    pub(crate) next_outgoing_delivery_id: DeliveryNumber,
    pub(crate) incoming_window: TransferNumber,
    pub(crate) outgoing_window: TransferNumber,
    pub(crate) handle_max: Handle,
    remote_handle_max: u32,

    // remote amqp states
    pub(crate) incoming_channel: Option<IncomingChannel>,
    // initialize with 0 first and change after receiving the remote Begin
    pub(crate) next_incoming_id: TransferNumber,
    // The incoming window the peer still sees: the last one sent, less every
    // transfer that arrived since.
    pub(crate) announced_window: u32,
    pub(crate) receive_window: Arc<receive_window::ReceiveWindow>,
    pub(crate) remote_incoming_window: SequenceNo,
    // Outgoing transfers that are blocked by the remote-incoming-window
    pub(crate) remote_incoming_window_exhausted_buffer: VecDeque<BufferedTransfer>,

    // The remote-outgoing-window reflects the maximum number of incoming transfers that MAY
    // arrive without exceeding the remote endpoint’s outgoing-window. This value MUST be
    // decremented after every incoming transfer frame is received, and recomputed when in-
    // formed of the remote session endpoint state. When this window shrinks, it is an
    // indication of outstanding transfers. Settling outstanding transfers can cause the window
    // to grow.
    pub(crate) remote_outgoing_window: SequenceNo,

    // capabilities
    pub(crate) offered_capabilities: Option<Vec<Symbol>>,
    pub(crate) desired_capabilities: Option<Vec<Symbol>>,
    pub(crate) properties: Option<Fields>,

    // local links by output handle, with the attachment each handle is
    // allocated to
    pub(crate) session_route: Option<std::sync::Weak<tokio::sync::mpsc::Sender<SessionFrame>>>,
    pub(crate) link_name_by_output_handle: Slab<OutputLink>,
    pub(crate) link_by_name: HashMap<(Role, String), Option<LinkRelay<OutputAttachment>>>,
    pub(crate) link_by_input_handle: HashMap<InputHandle, LinkRelay<OutputAttachment>>,
    // Attachments whose own detach/close has been sent and is still awaiting
    // the peer's answer
    pub(crate) close_pending: HashSet<OutputAttachment>,
    pub(crate) retiring_links: HashMap<AttachmentId, RetiringLink>,
    // The role in a route key belongs to the peer.
    pub(crate) delivery_tag_by_id: HashMap<(Role, DeliveryNumber), DeliveryRoute>,
    pub(crate) delivery_routes: transfer_queue::Routes,
}

#[derive(Debug)]
pub(crate) struct RetiringLink {
    refused: bool,
    owner: crate::link::LinkRetirement,
    peer: Option<(crate::link::LinkEnd, LinkRelay<OutputAttachment>)>,
}

impl RetiringLink {
    fn finish(self, fallback: crate::link::LinkEnd) {
        let (end, relay) = self
            .peer
            .map_or((fallback, None), |(end, relay)| (end, Some(relay)));
        let end = if self.refused
            && matches!(
                end,
                crate::link::LinkEnd::Session(_) | crate::link::LinkEnd::Abandoned
            ) {
            crate::link::LinkEnd::AttachRefused(None)
        } else {
            end
        };
        self.owner.finish(end);
        drop(relay);
    }
}

#[derive(Debug)]
pub(crate) struct OutputLink {
    detached: Arc<std::sync::atomic::AtomicBool>,
    name: (Role, String),
    id: AttachmentId,
}

#[derive(Debug)]
pub(crate) struct DeliveryRoute {
    input: InputHandle,
    attachment: AttachmentId,
    tag: DeliveryTag,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

pub(crate) struct DispositionEchoes {
    ids: std::iter::Peekable<std::vec::IntoIter<DeliveryNumber>>,
    state: Option<fe2o3_amqp_types::messaging::DeliveryState>,
}

impl Iterator for DispositionEchoes {
    type Item = Disposition;

    fn next(&mut self) -> Option<Disposition> {
        let first = self.ids.next()?;
        let mut last = first;
        while self
            .ids
            .peek()
            .is_some_and(|next| last.checked_add(1) == Some(*next))
        {
            last = self.ids.next().expect("peeked route");
        }
        Some(Disposition {
            role: Role::Sender,
            first,
            last: Some(last),
            settled: true,
            state: self.state.clone(),
            batchable: false,
        })
    }
}

/// An outgoing transfer waiting for the peer's session window, with the
/// attachment it was made for.
pub(crate) type BufferedTransfer = (
    InputHandle,
    AttachmentId,
    Transfer,
    Payload,
    Option<transfer_queue::TransferSlots>,
);

impl Session {
    /// Creates a builder for [`Session`]
    pub fn builder() -> builder::Builder {
        builder::Builder::new()
    }

    cfg_not_wasm32! {
        /// Begins a new session with the default configurations
        ///
        /// # Default configuration
        ///
        /// | Field | Default Value |
        /// |-------|---------------|
        /// |`next_outgoing_id`| 0 |
        /// |`incoming_window`| [`DEFAULT_WINDOW`] |
        /// |`outgoing_window`| [`DEFAULT_WINDOW`] |
        /// |`handle_max`| `u32::MAX` |
        /// |`offered_capabilities` | `None` |
        /// |`desired_capabilities`| `None` |
        /// |`Properties`| `None` |
        ///
        /// # Example
        ///
        /// ```rust,ignore
        /// use fe2o3_amqp::Session;
        ///
        /// let session = Session::begin(&mut connection).await.unwrap();
        /// ```
        pub async fn begin(
            conn: &mut crate::connection::ConnectionHandle<()>,
        ) -> Result<SessionHandle<()>, BeginError> {
            Session::builder().begin(conn).await
        }
    }

    fn routed_frame(&self, body: SessionFrameBody, link: Option<&OutputLink>) -> SessionFrame {
        let mut frame = SessionFrame::new(self.outgoing_channel, body);
        frame.session_route = self.session_route.clone();
        frame.detached = link.map(|slot| slot.detached.clone());
        frame
    }

    /// Whether `id` still holds output handle `handle`: the one check every
    /// transfer, link flow and local detach passes before it goes out. Once
    /// the session sends the detach that ends an attachment (its own, or its
    /// reply to the peer's), the handle is released, and a frame the link
    /// made for that attachment, still queued or waiting for the peer's
    /// window, must not go out, even when a later attachment reuses the
    /// handle number. A half-open attachment retains its allocation only
    /// for the late Attach/Detach answer; close_pending forbids output meanwhile.
    pub(crate) fn is_current_output_attachment(
        &self,
        handle: &OutputHandle,
        id: AttachmentId,
    ) -> bool {
        self.link_name_by_output_handle
            .get(handle.0 as usize)
            .is_some_and(|slot| slot.id == id)
            && !self.close_pending.contains(&OutputAttachment {
                handle: handle.clone(),
                id,
            })
    }

    /// The frame for an outgoing transfer, or `None` when its attachment no
    /// longer holds its handle: then it takes no transfer-id, leaves the
    /// peer's window as it was, and its queue room is released.
    fn on_outgoing_transfer_inner(
        &mut self,
        input_handle: InputHandle,
        attachment: AttachmentId,
        mut transfer: Transfer,
        payload: Payload,
        queue_slot: Option<crate::session::transfer_queue::TransferSlots>,
    ) -> Result<Option<SessionFrame>, SessionInnerError> {
        if !self.is_current_output_attachment(&transfer.handle.clone().into(), attachment) {
            return Ok(None);
        }

        // Upon sending a transfer, the sending endpoint will increment its next-outgoing-id, decre-
        // ment its remote-incoming-window, and MAY (depending on policy) decrement its outgoing-
        // window.

        // TODO: What policy would result in a decrement in outgoing-window?

        let (queue_slot, route_slot) =
            queue_slot.map_or((None, None), |slots| (Some(slots.bytes), slots.route));
        if let Some(tag) = &transfer.delivery_tag {
            let delivery_id = self.next_outgoing_delivery_id;
            self.next_outgoing_delivery_id = delivery_id.wrapping_add(1);
            transfer.delivery_id = Some(delivery_id);
            if transfer_queue::needs_route(&transfer) {
                let permit = route_slot.expect("routed first Transfer owns admission");
                let replaced = self.delivery_tag_by_id.insert(
                    (Role::Receiver, delivery_id),
                    DeliveryRoute {
                        input: input_handle,
                        attachment,
                        tag: tag.clone(),
                        _permit: permit,
                    },
                );
                // AMQP serial arithmetic can wrap while an old route is
                // still unresolved. There is only one wire key at a time.
                drop(replaced);
            } else if transfer.aborted || transfer.settled == Some(true) {
                self.retire_matching_routes(|(role, _), route| {
                    *role == Role::Receiver && route.attachment == attachment && route.tag == *tag
                });
            }
        }

        self.next_outgoing_id = self.next_outgoing_id.wrapping_add(1);

        // The remote-incoming-window reflects the maximum number of outgoing
        // transfers that can be sent without exceeding the remote endpoint’s
        // incoming-window. This value MUST be decremented after every transfer
        // frame is sent, and recomputed when informed of the remote session
        // endpoint state.
        self.remote_incoming_window = self.remote_incoming_window.saturating_sub(1);

        // Numbering commits this Transfer ahead of any Detach reply in
        // the connection FIFO. Only loss of the entire Session can discard
        // its sequence number without stranding a sibling's window.
        let body = SessionFrameBody::Transfer {
            performative: transfer,
            payload,
        };
        let mut frame = self.routed_frame(body, None);
        frame.queue_slot = queue_slot;
        Ok(Some(frame))
    }

    /// Build a session-only flow that re-advertises the session window. It carries no link
    /// state (`handle` and the link fields are unset), so it only updates the peer's view of
    /// our session window via the advanced `next-incoming-id`.
    fn on_outgoing_session_flow(&mut self) -> SessionFrame {
        let flow = Flow {
            // Session flow states
            next_incoming_id: Some(self.next_incoming_id),
            incoming_window: self.announce_window(),
            next_outgoing_id: self.next_outgoing_id,
            outgoing_window: self.outgoing_window,
            // No link flow states: this is a session-only flow
            handle: None,
            delivery_count: None,
            link_credit: None,
            available: None,
            drain: false,
            echo: false,
            properties: None,
        };

        let body = SessionFrameBody::Flow(flow);
        self.routed_frame(body, None)
    }

    async fn on_incoming_flow_inner(
        &mut self,
        flow: Flow,
    ) -> Result<Option<(LinkFlow, AttachmentId)>, SessionInnerError> {
        // Handle session flow control
        //
        // When the endpoint receives a flow frame from its peer, it MUST update
        // the next-incoming-id directly from the next-outgoing-id of the frame,
        // and it MUST update the remote-outgoing- window directly from the
        // outgoing-window of the frame.
        self.next_incoming_id = flow.next_outgoing_id;
        self.remote_outgoing_window = flow.outgoing_window;

        // Sequence numbers wrap at 2^32. Subtract the transfers already sent
        // beyond the peer's acknowledgement; ordinary saturating addition would
        // grant the wrong window when either sequence crosses that boundary.
        let peer_next = flow
            .next_incoming_id
            .unwrap_or_else(|| *self.initial_outgoing_id.value());
        let in_flight = self.next_outgoing_id.wrapping_sub(peer_next);
        self.remote_incoming_window = flow.incoming_window.saturating_sub(in_flight);

        // Handle link flow control
        if let Ok(link_flow) = LinkFlow::try_from(flow) {
            let input_handle = InputHandle::from(link_flow.handle.clone());
            match self.link_by_input_handle.get_mut(&input_handle) {
                Some(link_relay) => {
                    return link_relay
                        .on_incoming_flow(link_flow)
                        .await
                        .map_err(Into::into);
                }
                None => return Err(SessionInnerError::UnattachedHandle), // End session with unattached handle?
            }
        }

        Ok(None)
    }

    pub(crate) fn reply_key(attach: &Attach) -> (Role, String) {
        let local = match attach.role {
            Role::Sender => Role::Receiver,
            Role::Receiver => Role::Sender,
        };
        (local, attach.name.clone())
    }

    fn transfer_allowed(&self) -> bool {
        self.outgoing_window != 0 && self.remote_incoming_window != 0
    }

    fn prepare_session_frames_from_buffered_transfers(
        &mut self,
        mut output_frame_buffer: Vec<SessionFrame>,
    ) -> Result<Vec<SessionFrame>, SessionInnerError> {
        // Drain the buffered transfers as much as possible
        while self.transfer_allowed() {
            if let Some((input_handle, attachment, transfer, payload, queue_slot)) =
                self.remote_incoming_window_exhausted_buffer.pop_front()
            {
                output_frame_buffer.extend(self.on_outgoing_transfer_inner(
                    input_handle,
                    attachment,
                    transfer,
                    payload,
                    queue_slot,
                )?);
            } else {
                break;
            }
        }
        Ok(output_frame_buffer)
    }

    /// Drain the buffered transfers frames and current transfer frame as much as possible
    fn prepare_session_frames_from_buffered_and_current_transfers(
        &mut self,
        output_frame_buffer: Vec<SessionFrame>,
        cur_input_handle: InputHandle,
        cur_attachment: AttachmentId,
        cur_transfer: Transfer,
        cur_payload: Payload,
        cur_queue_slot: Option<crate::session::transfer_queue::TransferSlots>,
    ) -> Result<Vec<SessionFrame>, SessionInnerError> {
        // Drain the buffered transfers first
        let mut frames =
            self.prepare_session_frames_from_buffered_transfers(output_frame_buffer)?;

        // Then process the current transfer if there is still space in the
        // remote-incoming-window
        if self.transfer_allowed() {
            frames.extend(self.on_outgoing_transfer_inner(
                cur_input_handle,
                cur_attachment,
                cur_transfer,
                cur_payload,
                cur_queue_slot,
            )?);
        } else {
            self.remote_incoming_window_exhausted_buffer.push_back((
                cur_input_handle,
                cur_attachment,
                cur_transfer,
                cur_payload,
                cur_queue_slot,
            ));
        }
        Ok(frames)
    }
}

impl endpoint::Session for Session {
    type AllocError = AllocLinkError;
    type BeginError = SessionStateError;
    type EndError = SessionStateError;
    type Error = SessionInnerError;
    type State = SessionState;

    fn local_state(&self) -> &Self::State {
        &self.local_state
    }

    fn report_unsettled_capacity(&self, cause: &crate::link::UnsettledCapacityExceeded) {
        if let Some(report) = &self.unsettled_capacity_reporter {
            (report.0)(cause);
        }
    }

    fn report_result(&self, result: &Result<(), SessionInnerError>) {
        if let Some(report) = &self.result_reporter {
            (report.0)(result);
        }
    }

    fn retire_links(&mut self, reason: SessionStopReason) {
        for (_, link) in self.retiring_links.drain() {
            link.finish(crate::link::LinkEnd::Session(reason.clone()));
        }
    }

    fn finish_detach_reply(&mut self, attachment: AttachmentId) {
        self.finish_link(attachment, crate::link::LinkEnd::Abandoned);
    }

    fn set_session_stop_reason(&mut self, reason: SessionStopReason) {
        let _ = self.session_stop_reason.set(reason);
    }

    fn session_stop_reason(&self) -> &Arc<OnceLock<SessionStopReason>> {
        &self.session_stop_reason
    }

    fn connection_stop_reason(&self) -> &Arc<OnceLock<ConnectionStopReason>> {
        &self.connection_stop_reason
    }

    fn outgoing_channel(&self) -> OutgoingChannel {
        self.outgoing_channel
    }

    fn allocate_link(
        &mut self,
        link_name: String,
        link_relay: Option<LinkRelay<()>>, // TODO: why is this `Option`?
    ) -> Result<OutputAttachment, Self::AllocError> {
        match &self.local_state {
            SessionState::Mapped => {}
            _ => {
                return Err(match self.session_stop_reason.get() {
                    // The session (or its connection) stopped; the reason is
                    // recorded before the session becomes Unmapped
                    Some(reason) => AllocLinkError::SessionStopped(reason.clone()),
                    None => match &self.local_state {
                        // The session is ending while the engine still runs; the
                        // stop reason is only recorded at engine exit, so `Ended`
                        // is accurate here (defensive fallback)
                        SessionState::EndSent
                        | SessionState::EndReceived
                        | SessionState::Discarding => {
                            #[cfg(feature = "tracing")]
                            tracing::warn!(
                                "allocate_link: session stop reason not recorded; reporting SessionStopped(Ended)"
                            );
                            #[cfg(feature = "log")]
                            log::warn!(
                                "allocate_link: session stop reason not recorded; reporting SessionStopped(Ended)"
                            );
                            AllocLinkError::SessionStopped(SessionStopReason::Ended)
                        }
                        // Not begun yet (or fully ended without a recorded stop):
                        // the session exists but is not mapped
                        _ => AllocLinkError::SessionNotMapped,
                    },
                });
            }
        };

        // A cancelled Attach waiter can leave an unbound local allocation.
        // Bound links have moved to link_by_input_handle; prune only pending
        // allocations whose receiving endpoint no longer exists.
        let orphaned: Vec<_> = self
            .link_by_name
            .values()
            .filter_map(|relay| match relay.as_ref()? {
                LinkRelay::Sender {
                    tx, output_handle, ..
                }
                | LinkRelay::Receiver {
                    tx, output_handle, ..
                } if tx.is_closed() => Some(output_handle.clone()),
                _ => None,
            })
            .collect();
        for attachment in orphaned {
            self.retire_link_allocation(&attachment);
        }

        let role = match &link_relay {
            Some(LinkRelay::Receiver { .. }) => Role::Receiver,
            _ => Role::Sender,
        };
        let link_name = (role, link_name);
        if self.link_by_name.contains_key(&link_name) {
            return Err(AllocLinkError::DuplicatedLinkName);
        }

        // The limit is fixed by Begin. Every previously allocated slot,
        // including a vacant one, is within it.
        let key = self.link_name_by_output_handle.vacant_key();
        let handle = u32::try_from(key)
            .ok()
            .filter(|h| *h <= self.remote_handle_max)
            .ok_or(AllocLinkError::HandleMaxExceeded(self.remote_handle_max))?;
        let retirement = link_relay.as_ref().and_then(LinkRelay::retirement);
        if let Some(link) = &retirement {
            let continuation = self
                .retiring_links
                .values()
                .any(|earlier| earlier.owner.observer().same(link.observer()));
            let allowed = if continuation {
                link.observer().submit(false, || {})
            } else {
                link.observer().admit()
            };
            if !allowed {
                return Err(AllocLinkError::SessionStopped(
                    self.session_stop_reason
                        .get()
                        .cloned()
                        .unwrap_or(SessionStopReason::Ended),
                ));
            }
        }

        // get a new entry index
        let entry = self.link_name_by_output_handle.vacant_entry();
        let attachment = OutputAttachment {
            handle: OutputHandle(handle),
            id: AttachmentId::allocate(),
        };

        entry.insert(OutputLink {
            detached: Default::default(),
            name: link_name.clone(),
            id: attachment.id,
        });
        if let Some(retirement) = retirement {
            // CloseOnly retains the original observer across wire handle allocation.
            self.retiring_links
                .retain(|_, existing| !existing.owner.observer().same(retirement.observer()));
            self.retiring_links.insert(
                attachment.id,
                RetiringLink {
                    refused: false,
                    owner: retirement,
                    peer: None,
                },
            );
        }
        let value = link_relay.map(|val| val.with_output_handle(attachment.clone()));
        self.link_by_name.insert(link_name, value);
        Ok(attachment)
    }

    fn allocate_incoming_link(
        &mut self,
        link_name: String,
        link_relay: LinkRelay<()>,
        input_handle: InputHandle,
    ) -> Result<OutputAttachment, Self::AllocError> {
        if self.link_by_input_handle.contains_key(&input_handle) {
            // The listener projects this existing collision refusal to HandleInUse.
            return Err(AllocLinkError::DuplicatedLinkName);
        }
        let key = match &link_relay {
            LinkRelay::Sender { .. } => (Role::Sender, link_name.clone()),
            LinkRelay::Receiver { .. } => (Role::Receiver, link_name.clone()),
        };
        match self.allocate_link(link_name, Some(link_relay)) {
            Ok(attachment) => {
                let value = self.link_by_name.get_mut(&key).unwrap().take().unwrap();
                self.install_relay(input_handle, value);
                Ok(attachment)
            }
            Err(err) => Err(err),
        }
    }

    /// This should only deallocate the output handle, and only while
    /// `attachment` still holds it. Returns whether it did. Transfers of the
    /// attachment still waiting for the peer's window can no longer go out,
    /// so they are dropped and their queue room released; other links'
    /// keep their order.
    fn retire_link_allocation(&mut self, attachment: &OutputAttachment) -> bool {
        let removed = self.deallocate_link(attachment);
        if removed {
            self.retire_attachment_routes(attachment.id);
            self.link_by_input_handle.retain(|_, relay| match relay {
                LinkRelay::Sender { output_handle, .. }
                | LinkRelay::Receiver { output_handle, .. } => output_handle.id != attachment.id,
            });
        }
        if removed {
            self.finish_link(attachment.id, crate::link::LinkEnd::Abandoned);
        }
        removed
    }

    fn deallocate_link(&mut self, attachment: &OutputAttachment) -> bool {
        // A half-open detach retains its allocation until its late Attach and
        // Detach answer arrive, but close_pending already forbids output.
        if !self
            .link_name_by_output_handle
            .get(attachment.handle.0 as usize)
            .is_some_and(|slot| slot.id == attachment.id)
        {
            return false;
        }
        let slot = self
            .link_name_by_output_handle
            .remove(attachment.handle.0 as usize);
        let _ = self.link_by_name.remove(&slot.name);
        self.remote_incoming_window_exhausted_buffer
            .retain(|(_, id, ..)| *id != attachment.id);
        true
    }

    fn bind_writer(
        &mut self,
        route: Option<std::sync::Weak<tokio::sync::mpsc::Sender<SessionFrame>>>,
    ) {
        self.session_route = route;
    }

    fn on_incoming_begin(
        &mut self,
        channel: IncomingChannel,
        begin: Begin,
    ) -> Result<(), Self::BeginError> {
        match self.local_state {
            SessionState::Unmapped => self.local_state = SessionState::BeginReceived,
            SessionState::BeginSent => self.local_state = SessionState::Mapped,
            _ => return Err(SessionStateError::IllegalState), // End session with unattached handle?
        }

        self.incoming_channel = Some(channel);
        self.next_incoming_id = begin.next_outgoing_id;
        self.remote_handle_max = begin.handle_max.0;
        self.remote_incoming_window = begin.incoming_window;
        self.remote_outgoing_window = begin.outgoing_window;

        Ok(())
    }

    async fn on_incoming_attach(&mut self, attach: Attach) -> Result<(), Self::Error> {
        let input_handle = InputHandle::from(attach.handle.clone());
        if self.link_by_input_handle.contains_key(&input_handle) {
            return Err(SessionInnerError::HandleInUse);
        }
        match self.link_by_name.get_mut(&Self::reply_key(&attach)) {
            Some(link) => match link.take() {
                Some(mut relay) => {
                    // Only Sender need to update the receiver settle mode
                    // because the sender needs to echo a disposition if
                    // rcv-settle-mode is 1
                    if let LinkRelay::Sender {
                        receiver_settle_mode,
                        ..
                    } = &mut relay
                    {
                        *receiver_settle_mode = attach.rcv_settle_mode.clone();
                    }

                    if let Some(link) = self.retiring_links.get_mut(&relay.attachment_id()) {
                        link.refused = match &relay {
                            LinkRelay::Sender { .. } => attach.target.is_none(),
                            LinkRelay::Receiver { .. } => attach.source.is_none(),
                        };
                    }

                    // The Session entry keeps its retirement duty if forwarding
                    // fails or the engine stops during this handoff.
                    relay.send(LinkFrame::Attach(attach)).await?;
                    self.install_relay(input_handle, relay);

                    Ok(())
                }
                None => {
                    // Link name is found but is already in use
                    Err(SessionInnerError::HandleInUse)
                }
            },
            None => Err(SessionInnerError::RemoteAttachingLinkNameNotFound), // End session with unattached handle?,
        }
    }

    async fn on_incoming_flow(
        &mut self,
        flow: Flow,
    ) -> Result<Option<SessionOutgoingItem>, Self::Error> {
        let outgoing_link_flow = self.on_incoming_flow_inner(flow).await?;
        if !matches!(self.local_state, SessionState::Mapped) {
            return Ok(None);
        }
        let outgoing_session_flow = match outgoing_link_flow {
            Some((flow, attachment)) => self.on_outgoing_flow(flow, attachment)?,
            None => None,
        };

        // Process buffered outgoing transfer frames if the updated remote-incoming-window is
        // greater than 0
        if self.transfer_allowed() && !self.remote_incoming_window_exhausted_buffer.is_empty() {
            let mut output_frame_buffer = Vec::with_capacity(
                self.remote_incoming_window_exhausted_buffer
                    .len()
                    .saturating_add(1),
            );
            if let Some(outgoing_session_flow) = outgoing_session_flow {
                output_frame_buffer.push(outgoing_session_flow);
            }
            let frames =
                self.prepare_session_frames_from_buffered_transfers(output_frame_buffer)?;
            Ok(Some(SessionOutgoingItem::MultipleFrames(frames)))
        } else {
            Ok(outgoing_session_flow.map(SessionOutgoingItem::SingleFrame))
        }
    }

    fn on_refused_incoming_transfer(&mut self) {
        // It took one of the peer's transfers and holds no slot.
        self.note_incoming_transfer();
        self.receive_window.changed.notify_one();
    }

    /// Handle an incoming transfer.
    ///
    /// Always returns `Ok(None)`: settlement of non-transactional deliveries is
    /// handled at the link level, so this session never produces an immediate
    /// disposition. The `Option<Disposition>` return is only used by the
    /// transactional session ([`crate::transaction::session::TxnSession`]) for
    /// the presumptive-outcome reply.
    async fn on_incoming_transfer(
        &mut self,
        transfer: Transfer,
        payload: Payload,
    ) -> Result<Option<Disposition>, Self::Error> {
        // Upon receiving a transfer, the receiving endpoint will increment the next-incoming-id to
        // match the implicit transfer-id of the incoming transfer plus one, as well as decrementing the
        // remote-outgoing-window, and MAY (depending on policy) decrement its incoming-window.
        self.note_incoming_transfer();
        let slot = self
            .receive_window
            .reserve()
            .ok_or(SessionInnerError::WindowViolation)?;

        let input_handle = InputHandle::from(transfer.handle.clone());
        let relay = self
            .link_by_input_handle
            .get_mut(&input_handle)
            .ok_or(SessionInnerError::UnattachedHandle)?;
        let attachment = relay.attachment_id();
        let routes = &self.delivery_tag_by_id;
        let pool = &self.delivery_routes;
        let change = relay
            .accept_transfer(transfer, payload, Some(slot), |id, tag| {
                if let Some(route) = routes.get(&(Role::Sender, id)) {
                    if route.attachment == attachment && route.tag == *tag {
                        return Ok(None);
                    }
                    return Err(LinkRelayError::InvalidTransfer);
                }
                pool.admit()
                    .map(Some)
                    .map_err(|maximum| LinkRelayError::DeliveryRouteLimit { maximum })
            })
            .await?;
        match change {
            Some(RouteChange::Add(id, tag, permit)) => {
                self.delivery_tag_by_id.insert(
                    (Role::Sender, id),
                    DeliveryRoute {
                        input: input_handle,
                        attachment,
                        tag,
                        _permit: permit,
                    },
                );
            }
            Some(RouteChange::Retire(id, tag)) => {
                let key = (Role::Sender, id);
                if self
                    .delivery_tag_by_id
                    .get(&key)
                    .is_some_and(|route| route.attachment == attachment && route.tag == tag)
                {
                    self.retire_route(&key);
                }
            }
            None => {}
        }
        Ok(None)
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    fn on_incoming_disposition(
        &mut self,
        disposition: Disposition,
    ) -> Result<Option<DispositionEchoes>, Self::Error> {
        let first = disposition.first;
        let mut ids = self.matching_route_ids(&disposition.role, first, disposition.last);
        ids.sort_unstable_by_key(|id| id.wrapping_sub(first));
        let terminal = disposition
            .state
            .as_ref()
            .is_some_and(|state| state.is_terminal());
        let mut echoes = Vec::new();
        for id in ids {
            let key = (disposition.role.clone(), id);
            let route = &self.delivery_tag_by_id[&key];
            let echo = match self.link_by_input_handle.get_mut(&route.input) {
                Some(relay) if relay.attachment_id() == route.attachment => relay
                    .on_incoming_disposition(
                        disposition.role.clone(),
                        disposition.settled,
                        disposition.state.clone(),
                        route.tag.clone(),
                    )?,
                _ => false,
            };
            if echo {
                echoes.push(id);
            } else if disposition.settled || (disposition.role == Role::Receiver && terminal) {
                self.retire_route(&key);
            }
        }
        // Coalesce consecutive IDs without spanning uint wraparound. Keep
        // just one decoded state until the engine sends each separate echo.
        echoes.sort_unstable();
        Ok((!echoes.is_empty()).then(|| DispositionEchoes {
            ids: echoes.into_iter().peekable(),
            state: disposition.state,
        }))
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    async fn on_incoming_detach(
        &mut self,
        detach: Detach,
    ) -> Result<Option<(Detach, AttachmentId)>, Self::Error> {
        #[cfg(feature = "tracing")]
        tracing::trace!(frame = ?detach);
        #[cfg(feature = "log")]
        log::trace!("RECV frame = {:?}", detach);
        // Remove the link by input handle
        let input_handle = InputHandle::from(detach.handle.clone());
        match self.link_by_input_handle.remove(&input_handle) {
            Some(mut link) => {
                let output_handle = match &link {
                    LinkRelay::Sender { output_handle, .. }
                    | LinkRelay::Receiver { output_handle, .. } => output_handle.clone(),
                };
                // The peer's dispositions for this link's deliveries are no
                // longer routed through the input handle, which a later link
                // may reuse, as qpid-proton drops a released link's
                // deliveries from its session. The link keeps its own
                // unsettled state for a resume.
                if let Some(slot) = self
                    .link_name_by_output_handle
                    .get(output_handle.handle.0 as usize)
                    .filter(|slot| slot.id == output_handle.id)
                {
                    slot.detached
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                self.retire_attachment_routes(output_handle.id);
                // If the link is in `close_pending`, this detach answers the
                // one the link sent itself; otherwise the peer detached the
                // link on its own.
                let remote_initiated = !self.close_pending.remove(&output_handle);
                if !remote_initiated {
                    // Ordinary detach already released its allocation on send;
                    // a half-open one kept this exact name/relay until now.
                    self.deallocate_link(&output_handle);
                }

                if let Some(retiring) = self.retiring_links.get_mut(&output_handle.id) {
                    use crate::link::LinkEnd;
                    // A refused Attach has no endpoint to resume. Both flags
                    // complete it, even if local teardown already sent Detach.
                    let refused = retiring.refused;
                    let end = if refused {
                        LinkEnd::AttachRefused(Some(detach.clone()))
                    } else {
                        LinkEnd::Detach {
                            detach: detach.clone(),
                            remote_initiated,
                        }
                    };
                    if remote_initiated {
                        // Keep the producer alive until the exact retirement
                        // is published, even if reply admission has to wait.
                        retiring.owner.select_peer(&end);
                        retiring.peer = Some((end, link));
                        return Ok(Some((
                            Detach {
                                handle: output_handle.clone().into(),
                                closed: refused || detach.closed,
                                error: None,
                            },
                            output_handle.id,
                        )));
                    }
                    if refused || detach.closed {
                        retiring.owner.observer().select(&end);
                        self.finish_link(output_handle.id, end);
                    }
                    if link
                        .send(LinkFrame::Detach(detach, output_handle.id))
                        .await
                        .is_err()
                    {
                        self.finish_link(output_handle.id, LinkEnd::Abandoned);
                    }
                    return Ok(None);
                }

                // Forward the detach into the link engine. If the peer
                // detached the link on its own, the relay returns the reply
                // detach; it is sent out via `on_outgoing_detach` (see the
                // trait doc), which releases the link bookkeeping.
                let response = link.on_incoming_detach(detach, remote_initiated).await;

                Ok(response.map(|reply| (reply, output_handle.id)))
            }
            None => {
                // The link is no longer registered: both sides closed it at
                // the same time, our reply to the peer's first detach removed
                // it, and the peer then answered the detach we sent for our
                // own close. That second detach is for a handle that no
                // longer exists, so it is dropped instead of ending the
                // session.
                #[cfg(feature = "tracing")]
                tracing::trace!(frame = ?detach, "incoming detach for an unattached handle is ignored");
                #[cfg(feature = "log")]
                log::trace!(
                    "incoming detach for an unattached handle is ignored: {:?}",
                    detach
                );
                Ok(None)
            }
        }
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(skip_all))]
    fn on_incoming_end(
        &mut self,
        _channel: IncomingChannel,
        end: End,
    ) -> Result<(), Self::EndError> {
        #[cfg(feature = "tracing")]
        tracing::trace!(end = ?end);
        #[cfg(feature = "log")]
        log::trace!("RECV end = {:?}", end);
        match self.local_state {
            SessionState::BeginSent | SessionState::BeginReceived | SessionState::Mapped => {
                self.local_state = SessionState::EndReceived;

                match end.error {
                    Some(err) => Err(SessionStateError::RemoteEndedWithError(err)),
                    None => Err(SessionStateError::RemoteEnded),
                }
            }
            SessionState::EndSent | SessionState::Discarding => {
                self.local_state = SessionState::Unmapped;

                if let Some(error) = end.error {
                    #[cfg(feature = "tracing")]
                    tracing::error!(remote_error = ?error);
                    #[cfg(feature = "log")]
                    log::error!("remote_error = {:?}", error);
                    return Err(SessionStateError::RemoteEndedWithError(error));
                }
                Ok(())
            }
            _ => Err(SessionStateError::IllegalState), // End session with illegal state?
        }
    }

    async fn send_begin(
        &mut self,
        writer: &mpsc::Sender<SessionFrame>,
    ) -> Result<(), Self::BeginError> {
        let begin = Begin {
            remote_channel: self.incoming_channel.map(Into::into),
            next_outgoing_id: self.next_outgoing_id,
            incoming_window: self.announce_window(),
            outgoing_window: self.outgoing_window,
            handle_max: self.handle_max.clone(),
            offered_capabilities: self.offered_capabilities.clone().map(Into::into),
            desired_capabilities: self.desired_capabilities.clone().map(Into::into),
            properties: self.properties.clone(),
        };
        let frame = SessionFrame::new(self.outgoing_channel, SessionFrameBody::Begin(begin));

        // check local states
        match &self.local_state {
            SessionState::Unmapped => {
                writer
                    .send(frame)
                    .await
                    // The receiving half must have dropped, and thus the `Connection`
                    // event loop has stopped.
                    .map_err(|_| {
                        SessionStateError::ConnectionStopped(connection_stop_reason_or_closed(
                            &self.connection_stop_reason,
                        ))
                    })?;
                self.local_state = SessionState::BeginSent;
            }
            SessionState::BeginReceived => {
                writer.send(frame).await.map_err(|_| {
                    SessionStateError::ConnectionStopped(connection_stop_reason_or_closed(
                        &self.connection_stop_reason,
                    ))
                })?;
                self.local_state = SessionState::Mapped;
            }
            _ => return Err(SessionStateError::IllegalState),
        }

        Ok(())
    }

    async fn send_end(
        &mut self,
        writer: &mpsc::Sender<SessionFrame>,
        error: Option<definitions::Error>,
    ) -> Result<(), Self::EndError> {
        // The state advances only once the connection has accepted the End.
        let next_state = match self.local_state {
            SessionState::Mapped => match error.is_some() {
                true => SessionState::Discarding,
                false => SessionState::EndSent,
            },
            SessionState::EndReceived => SessionState::Unmapped,
            _ => return Err(SessionStateError::IllegalState),
        };

        let frame = SessionFrame::new(self.outgoing_channel, SessionFrameBody::End(End { error }));
        writer
            .send(frame)
            .await
            // The receiving half must have dropped, and thus the `Connection`
            // event loop has stopped.
            .map_err(|_| {
                SessionStateError::ConnectionStopped(connection_stop_reason_or_closed(
                    &self.connection_stop_reason,
                ))
            })?;
        self.remote_incoming_window_exhausted_buffer.clear();
        self.local_state = next_state;
        Ok(())
    }

    fn on_outgoing_attach(&mut self, attach: Attach) -> Result<SessionFrame, Self::Error> {
        let slot = self
            .link_name_by_output_handle
            .get(attach.handle.0 as usize);
        Ok(self.routed_frame(SessionFrameBody::Attach(attach), slot))
    }

    fn on_outgoing_flow(
        &mut self,
        flow: LinkFlow,
        attachment: AttachmentId,
    ) -> Result<Option<SessionFrame>, Self::Error> {
        if !self.is_current_output_attachment(&flow.handle.clone().into(), attachment) {
            return Ok(None);
        }
        let flow = Flow {
            // Session flow states
            next_incoming_id: Some(self.next_incoming_id),
            incoming_window: self.announce_window(),
            next_outgoing_id: self.next_outgoing_id,
            outgoing_window: self.outgoing_window,
            // Link flow states
            handle: Some(flow.handle),
            delivery_count: flow.delivery_count,
            link_credit: flow.link_credit,
            available: flow.available,
            drain: flow.drain,
            echo: flow.echo,
            properties: flow.properties,
        };

        let slot = &self.link_name_by_output_handle[flow.handle.as_ref().unwrap().0 as usize];
        Ok(Some(
            self.routed_frame(SessionFrameBody::Flow(flow), Some(slot)),
        ))
    }

    /// Slots remain occupied while a frame waits in a link inbox. Consumption
    /// wakes the engine so it can replenish the peer's window even without a
    /// new inbound frame or application command.
    fn receive_window(&self) -> &Arc<receive_window::ReceiveWindow> {
        &self.receive_window
    }

    fn maybe_outgoing_session_flow(&mut self) -> Option<SessionOutgoingItem> {
        // Only send while the session is fully mapped; no flows are emitted during teardown.
        if !matches!(self.local_state, SessionState::Mapped) {
            return None;
        }

        // Transfers waiting on one link may hold more than half the window, so
        // a peer that sees none left gets whatever is free for the others.
        let available = self.receive_window.available();
        let free = available.saturating_sub(self.announced_window);
        if free >= (self.incoming_window / 2).max(1)
            || (self.announced_window == 0 && available > 0)
        {
            Some(SessionOutgoingItem::SingleFrame(
                self.on_outgoing_session_flow(),
            ))
        } else {
            None
        }
    }

    fn on_outgoing_transfer(
        &mut self,
        input_handle: InputHandle,
        attachment: AttachmentId,
        transfer: Transfer,
        payload: Payload,
        queue_slot: Option<crate::session::transfer_queue::TransferSlots>,
    ) -> Result<Option<SessionOutgoingItem>, Self::Error> {
        // A transfer of an ended attachment is not buffered for a later
        // window either.
        if !self.is_current_output_attachment(&transfer.handle.clone().into(), attachment) {
            return Ok(None);
        }
        // Check if remote-incoming-window is exhausted
        if !self.transfer_allowed() {
            // exhausted
            self.remote_incoming_window_exhausted_buffer.push_back((
                input_handle,
                attachment,
                transfer,
                payload,
                queue_slot,
            ));
            Ok(None)
        } else if self.remote_incoming_window_exhausted_buffer.is_empty() {
            // no buffered transfer
            Ok(self
                .on_outgoing_transfer_inner(
                    input_handle,
                    attachment,
                    transfer,
                    payload,
                    queue_slot,
                )?
                .map(SessionOutgoingItem::SingleFrame))
        } else {
            let output_frame_buffer = Vec::with_capacity(
                self.remote_incoming_window_exhausted_buffer
                    .len()
                    .saturating_add(1),
            );
            self.prepare_session_frames_from_buffered_and_current_transfers(
                output_frame_buffer,
                input_handle,
                attachment,
                transfer,
                payload,
                queue_slot,
            )
            .map(SessionOutgoingItem::MultipleFrames)
            .map(Some)
        }
    }

    fn on_outgoing_disposition(
        &mut self,
        disposition: Disposition,
        attachment: Option<AttachmentId>,
    ) -> Result<Option<SessionFrame>, Self::Error> {
        let slot = if let Some(id) = attachment {
            let Some((handle, slot)) = self
                .link_name_by_output_handle
                .iter()
                .find(|(_, slot)| slot.id == id)
            else {
                return Ok(None);
            };
            if !self.is_current_output_attachment(&OutputHandle(handle as u32), id) {
                return Ok(None);
            }
            Some(slot.detached.clone())
        } else {
            None
        };
        if !matches!(self.local_state, SessionState::Mapped) {
            return Ok(None);
        }
        if disposition.settled {
            let peer = match disposition.role {
                Role::Sender => Role::Receiver,
                Role::Receiver => Role::Sender,
            };
            for id in self.matching_route_ids(&peer, disposition.first, disposition.last) {
                let key = (peer.clone(), id);
                if attachment
                    .is_none_or(|attachment| self.delivery_tag_by_id[&key].attachment == attachment)
                {
                    self.retire_route(&key);
                }
            }
        }
        // Currently the sender cannot actively dispose any message
        // because the sender doesn't have access to the delivery_id

        // The remote-outgoing-window reflects the maximum number of incoming transfers that MAY
        // arrive without exceeding the remote endpoint’s outgoing-window. This value MUST be
        // decremented after every incoming transfer frame is received, and recomputed when in-
        // formed of the remote session endpoint state. When this window shrinks, it is an
        // indication of outstanding transfers. Settling outstanding transfers can cause the window
        // to grow.
        if disposition
            .state
            .as_ref()
            .map(|s| s.is_terminal())
            .unwrap_or(false)
        {
            let count = num_messages_settled_by_disposition(disposition.first, disposition.last);
            self.remote_outgoing_window = self.remote_outgoing_window.saturating_add(count);
        }

        let mut frame = self.routed_frame(SessionFrameBody::Disposition(disposition), None);
        frame.detached = slot;
        Ok(Some(frame))
    }

    /// The single outbound path for detach frames (see the trait doc).
    fn on_outgoing_detach(
        &mut self,
        detach: Detach,
        attachment: AttachmentId,
        expects_echo: bool,
    ) -> Option<SessionFrame> {
        let attachment = OutputAttachment {
            handle: detach.handle.clone().into(),
            id: attachment,
        };
        if !self.is_current_output_attachment(&attachment.handle, attachment.id) {
            // The attachment already ended: both sides closed at the same
            // time and the relay already answered the peer's detach, so this
            // one would only repeat it, or the handle now belongs to a later
            // attachment. The engine's own close/detach still completes — it
            // consumes the peer's detach that the relay forwarded.
            #[cfg(feature = "tracing")]
            tracing::debug!("Suppressing a detach for an attachment that already ended");
            #[cfg(feature = "log")]
            log::debug!("Suppressing a detach for an attachment that already ended");
            return None;
        }
        // Before its answering Attach, the relay still lives by name. Keep
        // that existing allocation for the late Attach/Detach, while the same
        // close_pending entry blocks every queued Transfer and link Flow.
        let slot = self
            .link_name_by_output_handle
            .get(attachment.handle.0 as usize)
            .expect("the attachment still owns its output slot");
        let pending_attach = expects_echo
            && self
                .link_by_name
                .get(&slot.name)
                .is_some_and(Option::is_some);
        if !pending_attach {
            self.deallocate_link(&attachment);
        }
        if expects_echo {
            // Only a detach the link sent itself will be answered by the
            // peer. An entry for any other detach would stay stale.
            self.close_pending.insert(attachment);
        }
        let body = SessionFrameBody::Detach(detach);
        Some(self.routed_frame(body, None))
    }
}

fn num_messages_settled_by_disposition(first: u32, last: Option<u32>) -> u32 {
    last.and_then(|last| last.checked_sub(first)).unwrap_or(0) + 1
}

cfg_transaction! {
    impl HandleDeclare for Session {
        // This should be unreachable, but an error is probably a better way
        fn allocate_transaction_id(
            &mut self,
        ) -> Result<fe2o3_amqp_types::transaction::TransactionId, AllocTxnIdError> {
            // Err(Error::amqp_error(AmqpError::NotImplemented, "Resource side transaction is not enabled".to_string()))
            Err(AllocTxnIdError::NotImplemented)
        }
    }

    impl HandleDischarge for Session {
        async fn commit_transaction(
            &mut self,
            _txn_id: fe2o3_amqp_types::transaction::TransactionId,
        ) -> Result<Result<Accepted, TransactionError>, Self::Error> {
            // FIXME: This should be impossible
            Ok(Err(TransactionError::UnknownId))
        }

        fn rollback_transaction(
            &mut self,
            _txn_id: fe2o3_amqp_types::transaction::TransactionId,
        ) -> Result<Result<Accepted, TransactionError>, Self::Error> {
            // FIXME: This should be impossible
            Ok(Err(TransactionError::UnknownId))
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let reason = self
            .session_stop_reason
            .get()
            .cloned()
            .unwrap_or(SessionStopReason::Ended);
        endpoint::Session::retire_links(self, reason);
    }
}

impl Session {
    fn finish_link(&mut self, attachment: AttachmentId, reason: crate::link::LinkEnd) {
        if let Some(link) = self.retiring_links.remove(&attachment) {
            link.finish(reason);
        }
    }
}

impl Session {
    fn install_relay(&mut self, input: InputHandle, relay: LinkRelay<OutputAttachment>) {
        match self.link_by_input_handle.entry(input) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(relay);
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                unreachable!("incoming handle checked before accepting an Attach")
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn seed_route(
        &mut self,
        role: Role,
        id: DeliveryNumber,
        input: InputHandle,
        tag: DeliveryTag,
    ) {
        let attachment = self.link_by_input_handle[&input].attachment_id();
        let permit = self.delivery_routes.admit().unwrap();
        self.delivery_tag_by_id.insert(
            (role, id),
            DeliveryRoute {
                input,
                attachment,
                tag,
                _permit: permit,
            },
        );
    }

    fn retire_route(&mut self, key: &(Role, DeliveryNumber)) {
        self.delivery_tag_by_id.remove(key);
    }

    fn retire_matching_routes(
        &mut self,
        mut matches: impl FnMut(&(Role, DeliveryNumber), &DeliveryRoute) -> bool,
    ) {
        let keys: Vec<_> = self
            .delivery_tag_by_id
            .iter()
            .filter(|(key, route)| matches(key, route))
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.retire_route(&key);
        }
    }

    fn retire_attachment_routes(&mut self, attachment: AttachmentId) {
        self.retire_matching_routes(|_, route| route.attachment == attachment);
    }

    fn matching_route_ids(
        &self,
        role: &Role,
        first: DeliveryNumber,
        last: Option<DeliveryNumber>,
    ) -> Vec<DeliveryNumber> {
        let width = last.unwrap_or(first).wrapping_sub(first);
        if width == 0 {
            return self
                .delivery_tag_by_id
                .contains_key(&(role.clone(), first))
                .then_some(first)
                .into_iter()
                .collect();
        }
        self.delivery_tag_by_id
            .keys()
            .filter_map(|(side, id)| {
                (side == role && id.wrapping_sub(first) <= width).then_some(*id)
            })
            .collect()
    }

    fn note_incoming_transfer(&mut self) {
        self.next_incoming_id = self.next_incoming_id.wrapping_add(1);
        self.remote_outgoing_window = self.remote_outgoing_window.saturating_sub(1);
        self.announced_window = self.announced_window.saturating_sub(1);
    }

    /// The window to put into a Begin or Flow that is about to be sent.
    fn announce_window(&mut self) -> u32 {
        self.announced_window = self.receive_window.available();
        self.announced_window
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock};

    use super::{
        num_messages_settled_by_disposition, Builder, Session, SessionFrame, SessionFrameBody,
        SessionOutgoingItem, SessionState, DEFAULT_WINDOW,
    };
    use crate::{
        endpoint::{InputHandle, OutgoingChannel, Session as _},
        link::LinkRelay,
    };
    use fe2o3_amqp_types::{
        definitions::Role,
        performatives::{Disposition, Transfer},
    };

    fn mapped_session() -> Session {
        Builder::new()
            .incoming_window(DEFAULT_WINDOW)
            .outgoing_window(DEFAULT_WINDOW)
            .into_session(
                OutgoingChannel(0),
                SessionState::Mapped,
                Arc::new(OnceLock::new()),
            )
    }

    fn session_flow(session: &mut Session) -> Option<fe2o3_amqp_types::performatives::Flow> {
        match session.maybe_outgoing_session_flow()? {
            SessionOutgoingItem::SingleFrame(SessionFrame {
                body: SessionFrameBody::Flow(flow),
                ..
            }) => Some(flow),
            _ => panic!("expected a single session flow frame"),
        }
    }

    #[test]
    fn one_links_held_transfers_leave_the_rest_of_the_window_usable() {
        for window in [0u32, 1, 8, 256] {
            let mut session = Builder::new().incoming_window(window).into_session(
                OutgoingChannel(0),
                SessionState::Mapped,
                Arc::new(OnceLock::new()),
            );
            session.announce_window();
            // A slow link keeps more than half of the window.
            let held = window * 5 / 8;
            let mut slow: Vec<_> = (0..held)
                .map(|_| {
                    session.note_incoming_transfer();
                    session.receive_window.reserve().unwrap()
                })
                .collect();
            assert!(session_flow(&mut session).is_none());
            // A fast link's transfers, each consumed at once, never find the
            // peer without a window.
            for _ in held..window * 5 {
                assert!(session.announced_window > 0, "{window}");
                session.note_incoming_transfer();
                drop(session.receive_window.reserve().unwrap());
                if let Some(flow) = session_flow(&mut session) {
                    assert_eq!(flow.incoming_window, window - held);
                }
            }
            // Refused transfers take from the peer's window and hold no slot.
            for _ in 0..window * 2 {
                assert!(session.announced_window > 0, "{window}");
                session.on_refused_incoming_transfer();
                session_flow(&mut session);
            }
            slow.clear();
            let reopened = session_flow(&mut session).map(|flow| flow.incoming_window);
            assert_eq!(reopened, (held > 0).then_some(window));
            assert!(session_flow(&mut session).is_none(), "one flow per change");
        }
    }

    /// Any frame that carries the window tells the peer, not only the
    /// session's own flow.
    #[test]
    fn a_link_flow_announces_the_window_too() {
        use crate::endpoint::{AttachmentId, LinkFlow};
        let mut session = mapped_session();
        let id = AttachmentId::allocate();
        session
            .link_name_by_output_handle
            .insert(super::OutputLink {
                detached: Arc::default(),
                name: (Role::Receiver, "link".into()),
                id,
            });
        session.announced_window = 1;
        let flow = LinkFlow {
            handle: 0.into(),
            ..Default::default()
        };
        let frame = session.on_outgoing_flow(flow, id).unwrap().unwrap();
        assert!(
            matches!(frame.body, SessionFrameBody::Flow(flow) if flow.incoming_window == DEFAULT_WINDOW)
        );
        assert!(session_flow(&mut session).is_none());
    }

    #[test]
    fn peer_disposition_ranges_visit_only_live_ids_and_cover_serial_wrap() {
        use crate::endpoint::InputHandle;
        use fe2o3_amqp_types::{definitions::Role, performatives::Disposition};
        let mut session = mapped_session();
        for (role, id) in [0, 1, 4, u32::MAX - 1, u32::MAX]
            .into_iter()
            .map(|id| (Role::Sender, id))
            .chain([(Role::Receiver, 0)])
        {
            session.delivery_tag_by_id.insert(
                (role, id),
                super::DeliveryRoute {
                    input: InputHandle(0),
                    attachment: crate::endpoint::AttachmentId::allocate(),
                    tag: vec![1].into(),
                    _permit: session.delivery_routes.admit().unwrap(),
                },
            );
        }
        let mut frame = Disposition {
            role: Role::Sender,
            first: u32::MAX - 1,
            last: Some(1),
            settled: true,
            state: None,
            batchable: false,
        };
        session.on_incoming_disposition(frame.clone()).unwrap();
        assert_eq!(session.delivery_tag_by_id.len(), 2);
        assert!(session.delivery_tag_by_id.contains_key(&(Role::Sender, 4)));
        assert!(session
            .delivery_tag_by_id
            .contains_key(&(Role::Receiver, 0)));
        // This used to enumerate all 2^32 possible IDs on the session driver.
        frame.first = 0;
        frame.last = Some(u32::MAX);
        session.on_incoming_disposition(frame).unwrap();
        assert_eq!(session.delivery_tag_by_id.len(), 1);
    }

    #[tokio::test]
    async fn a_terminal_continuation_retires_the_partial_delivery_route() {
        use crate::{
            link::{
                state::{LinkFlowState, LinkFlowStateInner},
                unsettled_store::Store,
            },
            Payload,
        };
        use fe2o3_amqp_types::definitions::ReceiverSettleMode;
        for aborted in [true, false] {
            let mut session = Builder::new()
                .incoming_window(4)
                .delivery_route_maximum(1)
                .into_session(
                    OutgoingChannel(0),
                    SessionState::Mapped,
                    Arc::new(OnceLock::new()),
                );
            let (tx, mut receiver) = tokio::sync::mpsc::channel(4);
            let unsettled = Arc::new(Store::new(None, None).unwrap());
            let flow = Arc::new(LinkFlowState::receiver(LinkFlowStateInner {
                prior_credit: 0,
                initial_delivery_count: 0,
                delivery_count: 0,
                link_credit: 4,
                available: 0,
                drain: false,
                properties: None,
            }));
            let allocation = session.allocate_link("receiver".into(), None).unwrap();
            let relay = LinkRelay::new_receiver(tx, flow, unsettled, ReceiverSettleMode::Second)
                .with_output_handle(allocation);
            session.install_relay(InputHandle(0), relay);
            let mut first: Transfer = serde_amqp::from_slice(&[
                0, 0x53, 0x14, 0xc0, 7, 4, 0x43, 0x43, 0xa0, 1, 0x55, 0x43,
            ])
            .unwrap();
            first.more = true;
            session
                .on_incoming_transfer(first.clone(), Payload::new())
                .await
                .unwrap();
            assert!(session.delivery_routes.admit().is_err());
            drop(receiver.recv().await);
            let mut continuation = first.clone();
            continuation.more = false;
            continuation.delivery_id = None;
            continuation.delivery_tag = None;
            continuation.message_format = None;
            continuation.aborted = aborted;
            continuation.settled = (!aborted).then_some(true);
            session
                .on_incoming_transfer(continuation, Payload::new())
                .await
                .unwrap();
            assert!(session.delivery_tag_by_id.is_empty());
            drop(receiver.recv().await);
            first.delivery_id = Some(1);
            first.delivery_tag = Some(vec![1].into());
            first.more = false;
            session
                .on_incoming_transfer(first, Payload::new())
                .await
                .unwrap();
            let relay = session.link_by_input_handle.get(&InputHandle(0)).unwrap();
            let attachment = relay.attachment_id();
            let disposition = Disposition {
                role: Role::Receiver,
                first: 1,
                last: None,
                settled: true,
                state: None,
                batchable: false,
            };
            session
                .on_outgoing_disposition(
                    disposition.clone(),
                    Some(crate::endpoint::AttachmentId::allocate()),
                )
                .unwrap();
            assert!(session.delivery_routes.admit().is_err());
            session
                .on_outgoing_disposition(disposition, Some(attachment))
                .unwrap();
            assert!(session.delivery_routes.admit().is_ok());
        }
    }

    #[tokio::test]
    async fn unread_transfers_hold_session_window_but_do_not_block_settlement() {
        use crate::{
            endpoint::InputHandle,
            link::{
                state::{LinkFlowState, LinkFlowStateInner},
                unsettled_store::Store,
                LinkFrame, LinkRelay,
            },
            Payload,
        };
        use fe2o3_amqp_types::{
            definitions::{ReceiverSettleMode, Role},
            performatives::{Disposition, Transfer},
        };
        let mut session = Builder::new().incoming_window(4).into_session(
            OutgoingChannel(0),
            SessionState::Mapped,
            Arc::new(OnceLock::new()),
        );
        // As the Begin does.
        session.announce_window();
        let (tx, mut inbox) = tokio::sync::mpsc::channel(6);
        let unsettled = Arc::new(Store::new(None, None).unwrap());
        let flow = Arc::new(LinkFlowState::receiver(LinkFlowStateInner {
            prior_credit: 0,
            initial_delivery_count: 0,
            delivery_count: 0,
            link_credit: 8,
            available: 0,
            drain: false,
            properties: None,
        }));
        let relay =
            LinkRelay::new_receiver(tx, flow, unsettled.clone(), ReceiverSettleMode::Second)
                .with_output_handle(crate::endpoint::OutputAttachment::for_tests(0));
        session.link_by_input_handle.insert(InputHandle(0), relay);
        let template: Transfer =
            serde_amqp::from_slice(&[0, 0x53, 0x14, 0xc0, 7, 4, 0x43, 0x43, 0xa0, 1, 0x55, 0x43])
                .unwrap();
        for id in 0..4 {
            let mut transfer = template.clone();
            transfer.delivery_id = Some(id);
            transfer.delivery_tag = Some(vec![id as u8].into());
            session
                .on_incoming_transfer(transfer, Payload::new())
                .await
                .unwrap();
            assert!(session.maybe_outgoing_session_flow().is_none());
        }
        assert_eq!(session.receive_window.available(), 0);
        session
            .on_incoming_disposition(Disposition {
                role: Role::Sender,
                first: 0,
                last: Some(3),
                settled: true,
                state: None,
                batchable: false,
            })
            .unwrap();
        assert!(unsettled.read().as_ref().unwrap().is_empty());
        assert_eq!(
            session.receive_window.available(),
            0,
            "settlement is not frame consumption"
        );
        let first = inbox.recv().await.unwrap();
        assert!(matches!(first, LinkFrame::Transfer { .. }));
        assert_eq!(
            session.receive_window.available(),
            0,
            "dequeue alone must retain the slot during processing"
        );
        drop(first);
        assert_eq!(session.receive_window.available(), 1);
        // The peer sees no window at all, so the first free slot is announced.
        let flow = session_flow(&mut session).expect("a closed window must reopen");
        assert_eq!(flow.incoming_window, 1);
        assert_eq!(flow.next_incoming_id, Some(4));
        // It now sees one, and the next waits for half the window.
        drop(inbox.recv().await.unwrap());
        assert!(session.maybe_outgoing_session_flow().is_none());
        drop(inbox.recv().await.unwrap());
        let flow = session_flow(&mut session).expect("consumption must reopen window");
        assert_eq!(flow.incoming_window, 3);
        drop(inbox);
        assert_eq!(
            session.receive_window.available(),
            4,
            "closing a child releases its queued slots"
        );
    }

    #[tokio::test]
    async fn excess_transfer_is_rejected_without_creating_an_unsettled_identity() {
        use crate::Payload;
        let mut session = Builder::new().incoming_window(0).into_session(
            OutgoingChannel(0),
            SessionState::Mapped,
            Arc::new(OnceLock::new()),
        );
        let transfer =
            serde_amqp::from_slice(&[0, 0x53, 0x14, 0xc0, 7, 4, 0x43, 0x43, 0xa0, 1, 0x55, 0x43])
                .unwrap();
        assert!(matches!(
            session.on_incoming_transfer(transfer, Payload::new()).await,
            Err(super::SessionInnerError::WindowViolation)
        ));
        assert!(session.delivery_tag_by_id.is_empty());
        assert_eq!(session.receive_window.available(), 0);
    }

    #[tokio::test]
    async fn peer_window_accounts_for_in_flight_transfers_across_sequence_wrap() {
        use fe2o3_amqp_types::performatives::Flow;
        let mut session = mapped_session();
        session.next_outgoing_id = 1;
        let mut flow = Flow {
            next_incoming_id: Some(u32::MAX - 1),
            incoming_window: 8,
            next_outgoing_id: 0,
            outgoing_window: 8,
            handle: None,
            delivery_count: None,
            link_credit: None,
            available: None,
            drain: false,
            echo: false,
            properties: None,
        };
        session.on_incoming_flow_inner(flow.clone()).await.unwrap();
        assert_eq!(session.remote_incoming_window, 5);
        flow.incoming_window = 2;
        session.on_incoming_flow_inner(flow.clone()).await.unwrap();
        assert_eq!(session.remote_incoming_window, 0);
        flow.next_incoming_id = Some(1);
        session.on_incoming_flow_inner(flow).await.unwrap();
        assert_eq!(session.remote_incoming_window, 2);
    }

    #[test]
    fn number_of_message_settled_by_disposition() {
        let first = 1;
        let last = Some(3);
        let count = num_messages_settled_by_disposition(first, last);
        assert_eq!(count, 3);

        let first = 1;
        let last = None;
        let count = num_messages_settled_by_disposition(first, last);
        assert_eq!(count, 1);

        // This should be impossible as the Link will sort the delivery_ids first
        let first = 3;
        let last = Some(1);
        let count = num_messages_settled_by_disposition(first, last);
        assert_eq!(count, 1);
    }

    #[test]
    fn maybe_outgoing_session_flow_fires_at_half_window() {
        let mut session = mapped_session();

        // Below half of the incoming window: no flow is due.
        session.announced_window = DEFAULT_WINDOW / 2 + 1;
        assert!(session.maybe_outgoing_session_flow().is_none());

        // At half of the incoming window: a session-only flow is due.
        session.announced_window = DEFAULT_WINDOW / 2;
        let item = session
            .maybe_outgoing_session_flow()
            .expect("session flow should be due");
        let flow = match item {
            SessionOutgoingItem::SingleFrame(SessionFrame {
                body: SessionFrameBody::Flow(flow),
                ..
            }) => flow,
            _ => panic!("expected a single session flow frame"),
        };

        // Session-only flow: no link handle and no link fields.
        assert!(flow.handle.is_none());
        assert!(flow.delivery_count.is_none());
        assert!(flow.link_credit.is_none());

        // The session window is re-advertised from the current session state.
        assert_eq!(flow.next_incoming_id, Some(session.next_incoming_id));
        assert_eq!(flow.incoming_window, session.incoming_window);
        assert_eq!(flow.next_outgoing_id, session.next_outgoing_id);
        assert_eq!(flow.outgoing_window, session.outgoing_window);

        // The peer now sees the whole window, so no flow is due immediately
        // after.
        assert_eq!(session.announced_window, DEFAULT_WINDOW);
        assert!(session.maybe_outgoing_session_flow().is_none());
    }

    #[tokio::test]
    async fn rejected_end_keeps_its_state_and_accepted_end_commits_once() {
        use crate::endpoint::Session as _;
        use std::mem::discriminant;
        use tokio::sync::mpsc;
        for (state, error, accepted) in [
            (SessionState::Mapped, false, SessionState::EndSent),
            (SessionState::Mapped, true, SessionState::Discarding),
            (SessionState::EndReceived, false, SessionState::Unmapped),
        ] {
            let error = error.then(|| {
                fe2o3_amqp_types::definitions::Error::new(
                    fe2o3_amqp_types::definitions::AmqpError::InternalError,
                    None,
                    None,
                )
            });
            let mut session = mapped_session();
            session.local_state = state.clone();
            let (writer, receiver) = mpsc::channel(1);
            drop(receiver);
            assert!(matches!(
                session.send_end(&writer, error.clone()).await,
                Err(super::SessionStateError::ConnectionStopped(_))
            ));
            assert_eq!(discriminant(&session.local_state), discriminant(&state));

            let (writer, mut receiver) = mpsc::channel(2);
            session.send_end(&writer, error).await.unwrap();
            assert_eq!(discriminant(&session.local_state), discriminant(&accepted));
            assert!(matches!(
                receiver.try_recv().unwrap().body,
                SessionFrameBody::End(_)
            ));
            assert!(session.send_end(&writer, None).await.is_err());
            assert!(receiver.try_recv().is_err());
        }
    }

    #[test]
    fn maybe_outgoing_session_flow_skips_when_not_mapped() {
        let mut session = mapped_session();
        session.local_state = SessionState::EndSent;
        session.announced_window = 0;

        assert!(session.maybe_outgoing_session_flow().is_none());
    }
}

#[cfg(test)]
mod local_stop_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Released(Arc<AtomicBool>);
    impl Drop for Released {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    #[tokio::test]
    async fn stop_returns_the_published_natural_protocol_result() {
        let (published, ready) = tokio::sync::oneshot::channel();
        let (outcome_tx, outcome) = crate::util::engine_outcome::EngineOutcome::channel();
        let task = tokio::spawn(async move {
            outcome_tx.complete(Err(Error::RemoteEnded), || {});
            published.send(()).unwrap();
        });
        ready.await.unwrap();
        let (control, _commands) = tokio::sync::mpsc::channel(1);
        let (outgoing, _outgoing_rx) = tokio::sync::mpsc::channel(1);
        let mut owner = SessionHandle {
            is_ended: false,
            engine_joined: false,
            engine_handle: task,
            outcome,
            control,
            outgoing: outgoing.into(),
            session_stop_reason: Arc::new(OnceLock::new()),
            link_listener: (),
            max_frame_size: 65532,
        };
        let end = owner.stop_and_join().await;
        assert_eq!(
            end.err().map(|e| e.to_string()),
            Some(Error::RemoteEnded.to_string())
        );
        owner.stop_and_join().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn natural_end_after_the_first_probe_before_abort_is_returned() {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let engine_barrier = barrier.clone();
        let (outcome_tx, mut outcome) = crate::util::engine_outcome::EngineOutcome::channel();
        let task = tokio::spawn(async move {
            engine_barrier.wait();
            outcome_tx.complete(Err(Error::RemoteEnded), || {});
            engine_barrier.wait();
        });
        outcome.before_stop = Some(Box::new(move || {
            barrier.wait();
            barrier.wait();
        }));
        let (control, _commands) = tokio::sync::mpsc::channel(1);
        let (outgoing, _outgoing_rx) = tokio::sync::mpsc::channel(1);
        let mut owner = SessionHandle {
            is_ended: false,
            engine_joined: false,
            engine_handle: task,
            outcome,
            control,
            outgoing: outgoing.into(),
            session_stop_reason: Arc::new(OnceLock::new()),
            link_listener: (),
            max_frame_size: 65532,
        };
        assert!(matches!(
            owner.stop_and_join().await,
            Err(Error::RemoteEnded)
        ));
        owner.stop_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn stop_returns_a_real_task_panic_without_a_natural_result() {
        let (outcome_tx, outcome) = crate::util::engine_outcome::EngineOutcome::channel();
        let (panicking, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _sender = outcome_tx;
            panicking.send(()).unwrap();
            panic!("engine task panic");
        });
        ready.await.unwrap();
        let (control, _commands) = tokio::sync::mpsc::channel(1);
        let (outgoing, _outgoing_rx) = tokio::sync::mpsc::channel(1);
        let mut owner = SessionHandle {
            is_ended: false,
            engine_joined: false,
            engine_handle: task,
            outcome,
            control,
            outgoing: outgoing.into(),
            session_stop_reason: Arc::new(OnceLock::new()),
            link_listener: (),
            max_frame_size: 65532,
        };
        assert!(
            matches!(owner.stop_and_join().await, Err(Error::JoinError(error)) if error.is_panic())
        );
        owner.stop_and_join().await.unwrap();
    }

    #[tokio::test]
    async fn stop_joins_a_blocked_engine_without_protocol_cleanup_or_detached_work() {
        let released = Arc::new(AtomicBool::new(false));
        let owned = released.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (outcome_tx, outcome) = crate::util::engine_outcome::EngineOutcome::channel();
        let task = tokio::spawn(async move {
            let _released = Released(owned);
            let _outcome = outcome_tx;
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.unwrap();
        let (control, mut commands) = tokio::sync::mpsc::channel(1);
        let (outgoing, _outgoing_rx) = tokio::sync::mpsc::channel(1);
        let mut owner = SessionHandle {
            is_ended: false,
            engine_joined: false,
            engine_handle: task,
            outcome,
            control,
            outgoing: outgoing.into(),
            session_stop_reason: Arc::new(OnceLock::new()),
            link_listener: (),
            max_frame_size: 65532,
        };
        owner.stop_and_join().await.unwrap();
        owner.stop_and_join().await.unwrap();
        assert!(released.load(Ordering::Acquire));
        assert!(matches!(
            owner.session_stop_reason.get(),
            Some(SessionStopReason::Stopped)
        ));
        drop(owner);
        assert!(matches!(
            commands.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));
    }
}
