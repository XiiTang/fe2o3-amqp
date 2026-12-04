//! Defines traits for session implementations

use std::future::Future;

use std::sync::{Arc, OnceLock};

use fe2o3_amqp_types::{
    definitions::Error,
    performatives::{Attach, Begin, Detach, Disposition, End, Flow, Transfer},
};

use tokio::sync::mpsc;

use crate::{
    connection::ConnectionStopReason,
    link::{LinkRelay, SessionStopReason},
    session::frame::{SessionFrame, SessionOutgoingItem},
    Payload, SendBound,
};

use super::{
    AttachmentId, IncomingChannel, InputHandle, LinkFlow, OutgoingChannel, OutputAttachment,
};

pub(crate) trait Session {
    type AllocError: SendBound;
    type BeginError: SendBound;
    type EndError: SendBound;
    type Error: SendBound;
    type State;

    fn local_state(&self) -> &Self::State;

    /// Record why the session (or its connection) stopped
    ///
    /// Only succeeds if the stop reason has not been recorded yet; a later
    /// call is a no-op (the first recorded reason wins).
    fn retire_links(&mut self, _reason: SessionStopReason) {}

    fn finish_detach_reply(&mut self, _attachment: crate::endpoint::AttachmentId) {}

    fn set_session_stop_reason(&mut self, reason: SessionStopReason);

    fn report_unsettled_capacity(&self, cause: &crate::link::UnsettledCapacityExceeded);

    /// The engine's accepted End result or first native failure, before its
    /// reply or error-End cleanup.
    fn report_result(&self, result: &Result<(), crate::session::error::SessionInnerError>);

    /// The shared cell holding why the session (or its connection) stopped
    fn session_stop_reason(&self) -> &Arc<OnceLock<SessionStopReason>>;

    /// The shared cell holding why the connection stopped
    fn connection_stop_reason(&self) -> &Arc<OnceLock<ConnectionStopReason>>;

    fn outgoing_channel(&self) -> OutgoingChannel;

    // Allocate new local handle for new Link
    fn allocate_link(
        &mut self,
        link_name: String,
        link_relay: Option<LinkRelay<()>>,
    ) -> Result<OutputAttachment, Self::AllocError>;

    fn allocate_incoming_link(
        &mut self,
        link_name: String,
        link_relay: LinkRelay<()>,
        input_handle: InputHandle,
    ) -> Result<OutputAttachment, Self::AllocError>;

    /// Release the link's bookkeeping (name and output handle) while
    /// `attachment` still holds the handle. Returns whether it did.
    fn deallocate_link(&mut self, attachment: &OutputAttachment) -> bool;

    /// Retire a reply the allocator never took, including its unattached relay.
    fn retire_link_allocation(&mut self, attachment: &OutputAttachment) -> bool {
        self.deallocate_link(attachment)
    }

    fn on_incoming_begin(
        &mut self,
        channel: IncomingChannel,
        begin: Begin,
    ) -> Result<(), Self::BeginError>;

    fn on_incoming_attach(
        &mut self,
        attach: Attach,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// An `Ok(Some(link_flow))` means an immediate echo of the link flow is requested
    fn on_incoming_flow(
        &mut self,
        flow: Flow,
    ) -> impl Future<Output = Result<Option<SessionOutgoingItem>, Self::Error>> + Send;

    /// Consume a refused Transfer only in session window/sequence accounting.
    fn on_refused_incoming_transfer(&mut self);

    /// Handle an incoming transfer.
    ///
    /// An `Ok(Some(Disposition))` is produced only by the transactional session
    /// implementation ([`crate::transaction::session::TxnSession`]) as the
    /// presumptive-outcome reply required when a posted transfer is received
    /// (AMQP §4.4.1). Non-transactional implementations MUST return `Ok(None)`,
    /// since settlement of ordinary deliveries is handled at the link level.
    /// The session engine sends the reply in the live path; the transaction
    /// discharge path consumes it via `SessionControl::Disposition`.
    fn on_incoming_transfer(
        &mut self,
        transfer: Transfer,
        payload: Payload,
    ) -> impl Future<Output = Result<Option<Disposition>, Self::Error>> + Send;

    /// An `Ok(Some(Disposition))` means an immediate disposition should be sent back
    fn on_incoming_disposition(
        &mut self,
        disposition: Disposition,
    ) -> Result<Option<crate::session::DispositionEchoes>, Self::Error>;

    /// Handle an incoming detach. Returns the detach to send back, with the
    /// attachment it ends, when the peer detached the link on its own, or
    /// `None` when it only answers a detach the link sent itself. The reply
    /// is not sent here; the engine sends it through
    /// [`Session::on_outgoing_detach`].
    fn on_incoming_detach(
        &mut self,
        detach: Detach,
    ) -> impl Future<Output = Result<Option<(Detach, AttachmentId)>, Self::Error>> + Send;

    fn on_incoming_end(&mut self, channel: IncomingChannel, end: End)
        -> Result<(), Self::EndError>;

    // Handling SessionFrames
    async fn send_begin(
        &mut self,
        writer: &mpsc::Sender<SessionFrame>,
    ) -> Result<(), Self::BeginError>;

    fn send_end(
        &mut self,
        writer: &mpsc::Sender<SessionFrame>,
        error: Option<Error>,
    ) -> impl Future<Output = Result<(), Self::EndError>> + Send;

    // Intercepting LinkFrames
    fn on_outgoing_attach(&mut self, attach: Attach) -> Result<SessionFrame, Self::Error>;

    /// The frame for a link's flow, or `None` when its attachment no longer
    /// holds its output handle.
    fn on_outgoing_flow(
        &mut self,
        flow: LinkFlow,
        attachment: AttachmentId,
    ) -> Result<Option<SessionFrame>, Self::Error>;

    /// Returns a session-only flow (no link handle) when the session should proactively
    /// re-advertise its window after receiving transfers. Called by the session engine after
    /// every incoming transfer; returns `None` when no flow is due.
    fn receive_window(&self) -> &Arc<crate::session::receive_window::ReceiveWindow>;

    fn maybe_outgoing_session_flow(&mut self) -> Option<SessionOutgoingItem>;

    /// The frames to send for a link's transfer: none when the peer's window
    /// is closed (it waits) or its attachment no longer holds its output
    /// handle (it is dropped).
    fn on_outgoing_transfer(
        &mut self,
        input_handle: InputHandle,
        attachment: AttachmentId,
        transfer: Transfer,
        payload: Payload,
        queue_slot: Option<crate::session::transfer_queue::TransferSlots>,
    ) -> Result<Option<SessionOutgoingItem>, Self::Error>;

    fn on_outgoing_disposition(
        &mut self,
        disposition: Disposition,
        attachment: Option<AttachmentId>,
    ) -> Result<SessionFrame, Self::Error>;

    fn on_observed_close(
        &mut self,
        link: &crate::link::LinkEndObserver,
        progress: tokio::sync::watch::Sender<crate::session::CloseProgress>,
    ) -> Option<SessionFrame>;

    /// Send a detach frame out and release the link's bookkeeping.
    ///
    /// Set `expects_echo` when the link sent the detach itself and is
    /// waiting for the peer's answer: the output handle is recorded so that
    /// answer can be recognized. Leave it unset when this detach answers a
    /// detach the peer sent itself.
    ///
    /// Returns `None` when `attachment` no longer holds the handle: both
    /// sides closed at the same time and the relay already answered the
    /// peer's detach, so this detach would only repeat that answer, or the
    /// handle went to a later attachment.
    fn on_outgoing_detach(
        &mut self,
        detach: Detach,
        attachment: AttachmentId,
        expects_echo: bool,
    ) -> Option<SessionFrame>;
}
