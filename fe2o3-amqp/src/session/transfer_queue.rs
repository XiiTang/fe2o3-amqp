//! Bound encoded transfers while a peer closes its session receive window.
//! Waiting publishers retain their own input; the session driver keeps running.
use crate::link::LinkFrame;
use crate::link::LinkStateError;
use fe2o3_amqp_types::performatives::Transfer;
use std::sync::Arc;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
const RETAINED_BYTES: usize = 32 * 1024 * 1024;
/// What a transfer frame retains beyond its payload.
const FRAME_OVERHEAD: usize = 1024;
/// The largest payload one transfer frame may carry into the queue. A link
/// splits every delivery into frames no larger than this and the peer's
/// max-frame-size (`SenderLink::split_transfer`), so the queue never has to
/// refuse a frame of a message the link may carry.
pub(crate) const MAX_FRAME_PAYLOAD: usize = RETAINED_BYTES - FRAME_OVERHEAD;

#[derive(Clone, Debug)]
pub(crate) struct Routes {
    permits: Arc<Semaphore>,
    maximum: usize,
}

impl Routes {
    pub(crate) const DEFAULT: usize = 65_536;

    pub(crate) fn new(maximum: usize) -> Self {
        let maximum = maximum.min(Semaphore::MAX_PERMITS);
        Self {
            permits: Arc::new(Semaphore::new(maximum)),
            maximum,
        }
    }

    pub(crate) fn admit(&self) -> Result<OwnedSemaphorePermit, usize> {
        self.permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| self.maximum)
    }
}

/// Whether a first Transfer leaves an identity for later settlement.
pub(crate) fn needs_route(transfer: &Transfer) -> bool {
    transfer.delivery_tag.is_some() && !transfer.aborted && !transfer.settled.unwrap_or(false)
}

#[derive(Debug)]
pub(crate) struct TransferSlots {
    pub(crate) bytes: OwnedSemaphorePermit,
    pub(crate) route: Option<OwnedSemaphorePermit>,
}

#[derive(Clone, Debug)]
pub(crate) struct Sender {
    tx: mpsc::Sender<LinkFrame>,
    bytes: Arc<Semaphore>,
    routes: Routes,
}
/// The queue refused a transfer frame: it is closed.
#[derive(Debug)]
pub(crate) struct Refused;
/// Room the queue holds for one transfer frame.
#[derive(Debug)]
pub(crate) struct Room {
    bytes: tokio::sync::OwnedSemaphorePermit,
    slot: mpsc::OwnedPermit<LinkFrame>,
    routes: Routes,
}
impl Room {
    /// Hands `frame`, a transfer, to the queue.
    pub(crate) fn send(self, frame: LinkFrame) {
        let LinkFrame::Transfer { performative, .. } = &frame else {
            unreachable!("transfer room is used only by a Transfer");
        };
        assert!(
            !needs_route(performative),
            "routed first Transfer uses first-frame admission"
        );
        Admitted {
            room: self,
            route: None,
        }
        .send(frame);
    }

    pub(crate) fn admit_first(self, transfer: &Transfer) -> Result<Admitted, LinkStateError> {
        let route = needs_route(transfer)
            .then(|| {
                self.routes
                    .admit()
                    .map_err(|maximum| LinkStateError::DeliveryRouteLimit { maximum })
            })
            .transpose()?;
        Ok(Admitted { room: self, route })
    }
}

pub(crate) struct Admitted {
    room: Room,
    route: Option<OwnedSemaphorePermit>,
}

impl Admitted {
    pub(crate) fn send(self, mut frame: LinkFrame) {
        let LinkFrame::Transfer {
            queue_slot,
            performative,
            ..
        } = &mut frame
        else {
            unreachable!("first-frame admission is used only by a Transfer");
        };
        assert_eq!(self.route.is_some(), needs_route(performative));
        *queue_slot = Some(TransferSlots {
            bytes: self.room.bytes,
            route: self.route,
        });
        self.room.slot.send(frame);
    }
}
pub(crate) fn channel(capacity: usize, routes: Routes) -> (Sender, mpsc::Receiver<LinkFrame>) {
    let (tx, rx) = mpsc::channel(capacity);
    (
        Sender {
            routes,
            ..Sender::from(tx)
        },
        rx,
    )
}
impl From<mpsc::Sender<LinkFrame>> for Sender {
    fn from(tx: mpsc::Sender<LinkFrame>) -> Self {
        Self {
            tx,
            bytes: Arc::new(Semaphore::new(RETAINED_BYTES)),
            routes: Routes::new(Routes::DEFAULT),
        }
    }
}
impl Sender {
    /// Attach and Detach spend their reserved queue slot inside the original
    /// Link scope's synchronous submit check.
    pub(crate) async fn send_link_control(
        &self,
        frame: LinkFrame,
        observer: Option<&crate::link::LinkEndObserver>,
    ) -> Result<(), Refused> {
        let Some(observer) = observer else {
            return self.send(frame).await.map_err(|_| Refused);
        };
        let slot = self.tx.reserve().await.map_err(|_| Refused)?;
        let detach = matches!(frame, LinkFrame::Detach(..));
        let mut output = Some((slot, frame));
        if observer.submit(detach, || {
            let (slot, frame) = output.take().expect("one link control submission");
            slot.send(frame);
        }) {
            Ok(())
        } else {
            Err(Refused)
        }
    }
    pub(crate) fn try_send_detach(
        &self,
        frame: LinkFrame,
        observer: Option<&crate::link::LinkEndObserver>,
    ) -> bool {
        let Some(observer) = observer else {
            return self.try_send(frame).is_ok();
        };
        let Ok(slot) = self.tx.try_reserve() else {
            return false;
        };
        let mut output = Some((slot, frame));
        observer.submit(true, || {
            let (slot, frame) = output.take().expect("one drop Detach submission");
            slot.send(frame);
        })
    }
    pub(crate) async fn control_room(&self) -> Result<mpsc::Permit<'_, LinkFrame>, Refused> {
        self.tx.reserve().await.map_err(|_| Refused)
    }

    /// [`Self::control_room`] that borrows nothing.
    pub(crate) async fn owned_control_room(self) -> Option<mpsc::OwnedPermit<LinkFrame>> {
        self.tx.reserve_owned().await.ok()
    }

    pub(crate) fn routes(&self) -> Routes {
        self.routes.clone()
    }

    pub async fn send(&self, frame: LinkFrame) -> Result<(), mpsc::error::SendError<LinkFrame>> {
        assert!(
            !matches!(frame, LinkFrame::Transfer { .. }),
            "Transfers use reserved queue room"
        );
        self.tx.send(frame).await
    }
    /// Room for one transfer frame of `payload_len` bytes: its share of the
    /// retained bytes, then a queue slot. Holding it takes nothing else; it
    /// is given back when dropped unsent.
    pub(crate) async fn reserve(&self, payload_len: usize) -> Result<Room, Refused> {
        let size = retained(payload_len).ok_or(Refused)?;
        let bytes = tokio::select! {
            _ = self.tx.closed() => return Err(Refused),
            permit = self.bytes.clone().acquire_many_owned(size as u32) => permit.map_err(|_| Refused)?,
        };
        let slot = self.tx.clone().reserve_owned().await.map_err(|_| Refused)?;
        Ok(Room {
            bytes,
            slot,
            routes: self.routes.clone(),
        })
    }
    #[allow(
        clippy::result_large_err,
        reason = "preserve the unsent inline frame without allocating on queue refusal"
    )]
    pub fn try_send(&self, frame: LinkFrame) -> Result<(), mpsc::error::TrySendError<LinkFrame>> {
        assert!(
            !matches!(frame, LinkFrame::Transfer { .. }),
            "Transfers use reserved queue room"
        );
        self.tx.try_send(frame)
    }
}

/// The bytes a transfer frame of `payload_len` retains. Every frame was split
/// to at most `MAX_FRAME_PAYLOAD`; a larger one could never get its bytes, so
/// it is refused rather than left waiting.
fn retained(payload_len: usize) -> Option<usize> {
    debug_assert!(
        payload_len <= MAX_FRAME_PAYLOAD,
        "a transfer frame of {payload_len} bytes bypassed the link's frame split"
    );
    (payload_len <= MAX_FRAME_PAYLOAD).then_some(payload_len + FRAME_OVERHEAD)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        endpoint::{AttachmentId, InputHandle, OutgoingChannel, Session as _},
        session::{Session, SessionState},
        Payload,
    };
    use fe2o3_amqp_types::performatives::Detach;
    use std::sync::OnceLock;
    async fn send_transfer(writer: &Sender, frame: LinkFrame) -> Result<(), Refused> {
        let LinkFrame::Transfer { payload, .. } = &frame else {
            unreachable!()
        };
        writer.reserve(payload.len()).await?.send(frame);
        Ok(())
    }
    /// A transfer on output handle 0, of `attachment`.
    fn transfer_of(attachment: AttachmentId, id: u32) -> LinkFrame {
        let mut performative: fe2o3_amqp_types::performatives::Transfer =
            serde_amqp::from_slice(&[0, 0x53, 0x14, 0xc0, 7, 4, 0x43, 0x43, 0xa0, 1, 0x55, 0x43])
                .unwrap();
        performative.delivery_id = Some(id);
        performative.settled = Some(true);
        performative.delivery_tag = Some(vec![id as u8].into());
        LinkFrame::Transfer {
            input_handle: InputHandle(0),
            attachment,
            performative,
            payload: Payload::from_static(b"data"),
            window_slot: None,
            credit: None,
            queue_slot: None,
        }
    }
    /// A transfer for queue tests, which no session sees.
    fn transfer(id: u32) -> LinkFrame {
        transfer_of(AttachmentId::allocate(), id)
    }
    #[tokio::test]
    async fn link_control_checks_scope_when_it_gets_queue_room() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (tx, mut rx) = mpsc::channel(1);
        let writer = Sender {
            tx,
            bytes: Arc::new(Semaphore::new(0)),
            routes: Routes::new(Routes::DEFAULT),
        };
        let refused = Arc::new(AtomicBool::new(false));
        let observer = crate::link::LinkEndObserver::with_checkpoints(
            || true,
            {
                let refused = refused.clone();
                move |detach, commit| {
                    assert!(detach);
                    if refused.load(Ordering::Acquire) {
                        return false;
                    }
                    commit();
                    true
                }
            },
            |_| {},
            |_| {},
        );
        let attachment = AttachmentId::allocate();
        let detach = || {
            LinkFrame::Detach(
                Detach {
                    handle: 0u32.into(),
                    closed: true,
                    error: None,
                },
                attachment,
            )
        };
        writer.send(detach()).await.unwrap();
        let pending = writer.send_link_control(detach(), Some(&observer));
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        refused.store(true, Ordering::Release);
        assert!(matches!(rx.recv().await, Some(LinkFrame::Detach(..))));
        assert!(pending.await.is_err());
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
    #[tokio::test]
    async fn zero_window_keeps_a_bounded_backlog_without_blocking_controls() {
        for local in [false, true] {
            check_window(local).await;
        }
    }
    async fn check_window(local: bool) {
        let (tx, mut rx) = mpsc::channel(2);
        let bytes = Arc::new(Semaphore::new(2 * 1028));
        let writer = Sender {
            tx,
            bytes: bytes.clone(),
            routes: Routes::new(Routes::DEFAULT),
        };
        let mut session = Session::builder().into_session(
            OutgoingChannel(0),
            SessionState::Mapped,
            Arc::new(OnceLock::new()),
        );
        let attachment = session.allocate_link("link".into(), None).unwrap();
        let next = session.next_outgoing_id;
        if local {
            session.outgoing_window = 0;
            session.remote_incoming_window = 2;
        }
        for id in 0..2 {
            send_transfer(&writer, transfer_of(attachment.id, id))
                .await
                .unwrap();
            let LinkFrame::Transfer {
                input_handle,
                attachment,
                performative,
                payload,
                queue_slot,
                ..
            } = rx.recv().await.unwrap()
            else {
                panic!()
            };
            assert!(session
                .on_outgoing_transfer(input_handle, attachment, performative, payload, queue_slot)
                .unwrap()
                .is_none());
        }
        assert_eq!(bytes.available_permits(), 0);
        assert_eq!(session.remote_incoming_window_exhausted_buffer.len(), 2);
        let waiting = send_transfer(&writer, transfer_of(attachment.id, 2));
        tokio::pin!(waiting);
        assert!(matches!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Pending
        ));
        // Controls never compete for the payload budget and the session driver
        // can consume them while waiting for an explicit peer window update.
        writer
            .send(LinkFrame::Detach(
                Detach {
                    handle: 1u32.into(),
                    closed: true,
                    error: None,
                },
                crate::endpoint::AttachmentId::allocate(),
            ))
            .await
            .unwrap();
        assert!(matches!(rx.recv().await.unwrap(), LinkFrame::Detach(_, _)));
        session.remote_incoming_window = 2;
        if local {
            assert!(session
                .prepare_session_frames_from_buffered_transfers(Vec::new())
                .unwrap()
                .is_empty());
            assert_eq!(session.next_outgoing_id, next);
            drop(session);
            waiting.await.unwrap();
            drop(rx.recv().await.unwrap());
            assert_eq!(bytes.available_permits(), 2 * 1028);
            return;
        }
        let frames = session
            .prepare_session_frames_from_buffered_transfers(Vec::new())
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(
            bytes.available_permits(),
            0,
            "forwarding to the connection retains the reservation"
        );
        assert!(matches!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Pending
        ));
        drop(frames);
        waiting.await.unwrap();
        drop(rx.recv().await.unwrap());
        assert_eq!(bytes.available_permits(), 2 * 1028);
    }
    #[tokio::test]
    async fn an_outstanding_first_transfer_reserves_the_last_route_before_fifo_handoff() {
        let routes = Routes::new(1);
        let (tx, mut rx) = channel(2, routes.clone());
        let mut session = Session::builder().into_session_with_routes(
            OutgoingChannel(0),
            SessionState::Mapped,
            Arc::new(OnceLock::new()),
            routes.clone(),
        );
        let attachment = session.allocate_link("link".into(), None).unwrap();
        let mut first = transfer_of(attachment.id, 0);
        if let LinkFrame::Transfer { performative, .. } = &mut first {
            performative.settled = None;
            tx.reserve(4)
                .await
                .unwrap()
                .admit_first(performative)
                .unwrap()
                .send(first);
        }
        let LinkFrame::Transfer {
            input_handle,
            attachment: id,
            performative,
            payload,
            queue_slot,
            ..
        } = rx.recv().await.unwrap()
        else {
            panic!("first Transfer")
        };
        assert!(session
            .on_outgoing_transfer(input_handle, id, performative, payload, queue_slot)
            .unwrap()
            .is_none());
        let second = transfer_of(attachment.id, 1);
        let LinkFrame::Transfer {
            mut performative, ..
        } = second
        else {
            unreachable!()
        };
        performative.settled = None;
        assert!(matches!(
            tx.reserve(4).await.unwrap().admit_first(&performative),
            Err(LinkStateError::DeliveryRouteLimit { maximum: 1 })
        ));
        session.remote_incoming_window = 1;
        assert_eq!(
            session
                .prepare_session_frames_from_buffered_transfers(Vec::new())
                .unwrap()
                .len(),
            1
        );
        assert!(routes.admit().is_err());
        drop(session);
        assert!(routes.admit().is_ok());
    }

    #[tokio::test]
    async fn cancellation_and_session_stop_release_waiters_and_byte_reservations() {
        let (tx, mut rx) = mpsc::channel(1);
        let bytes = Arc::new(Semaphore::new(1028));
        let writer = Sender {
            tx,
            bytes: bytes.clone(),
            routes: Routes::new(Routes::DEFAULT),
        };
        send_transfer(&writer, transfer(0)).await.unwrap();
        let retained = rx.recv().await.unwrap();
        {
            let waiting = send_transfer(&writer, transfer(1));
            tokio::pin!(waiting);
            assert!(matches!(
                futures_util::poll!(&mut waiting),
                std::task::Poll::Pending
            ));
        }
        assert_eq!(bytes.available_permits(), 0);
        let waiting = send_transfer(&writer, transfer(2));
        tokio::pin!(waiting);
        assert!(matches!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Pending
        ));
        drop(rx);
        assert!(
            waiting.await.is_err(),
            "closed session must wake even while its retained payload still owns all bytes"
        );
        drop(retained);
        assert_eq!(bytes.available_permits(), 1028);
    }
}
