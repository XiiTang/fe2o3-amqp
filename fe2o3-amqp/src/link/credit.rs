//! What a receiver needs to keep its link supplied with credit by what it
//! still holds, rather than by what it settled.

use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};

use tokio::sync::{mpsc, Notify};

use crate::endpoint::{LinkFlow, OutputAttachment};

use super::{LinkFrame, ReceiverFlowState};

/// The deliveries that spent a credit and still hold their ticket.
#[derive(Debug, Default)]
pub(crate) struct Tickets {
    live: AtomicU32,
    changed: Notify,
}

impl Tickets {
    pub(super) fn issue(self: &Arc<Self>) -> CreditTicket {
        self.live.fetch_add(1, Ordering::AcqRel);
        CreditTicket(self.clone())
    }

    /// The remaining credit or the held tickets went down.
    pub(super) fn changed(&self) {
        self.changed.notify_one();
    }
}

/// The link credit one delivery spent. While it is held,
/// [`Receiver::credit_due`](super::Receiver::credit_due) counts the delivery
/// as if the peer could still send it.
#[derive(Debug)]
pub struct CreditTicket(Arc<Tickets>);

impl Drop for CreditTicket {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::AcqRel);
        self.0.changed();
    }
}

/// Room for the Flow that refills a link's credit.
#[derive(Debug)]
pub struct CreditRoom {
    attachment: OutputAttachment,
    slot: mpsc::OwnedPermit<LinkFrame>,
}

impl CreditRoom {
    pub(super) fn refill(
        self,
        flow_state: &ReceiverFlowState,
        attachment: Option<&OutputAttachment>,
        window: u32,
        allowed: impl FnOnce() -> bool,
    ) -> bool {
        if attachment != Some(&self.attachment) {
            return false;
        }
        let mut state = flow_state.lock.write();
        let live = flow_state.tickets.live.load(Ordering::Acquire);
        if state.drain || !low(state.link_credit, live, window) || !allowed() {
            return false;
        }
        state.grant(window - live);
        let flow = LinkFlow {
            handle: self.attachment.handle.into(),
            delivery_count: Some(state.delivery_count),
            link_credit: Some(state.link_credit),
            ..Default::default()
        };
        drop(state);
        self.slot.send(LinkFrame::Flow(flow, self.attachment.id));
        true
    }
}

fn low(credit: u32, live: u32, window: u32) -> bool {
    credit.saturating_add(live) <= window / 2
}

pub(super) async fn due(
    flow_state: ReceiverFlowState,
    attachment: Option<OutputAttachment>,
    outgoing: crate::session::transfer_queue::Sender,
    window: u32,
) -> Option<CreditRoom> {
    let attachment = attachment?;
    loop {
        let changed = flow_state.tickets.changed.notified();
        let (credit, live) = {
            let state = flow_state.lock.read();
            (
                state.link_credit,
                flow_state.tickets.live.load(Ordering::Acquire),
            )
        };
        if low(credit, live, window) {
            break;
        }
        changed.await;
    }
    let slot = outgoing.owned_control_room().await?;
    Some(CreditRoom { attachment, slot })
}

#[cfg(test)]
mod tests {
    use std::sync::{atomic::AtomicU32, Arc, OnceLock};

    use fe2o3_amqp_types::{
        definitions::ReceiverSettleMode, messaging::Body, performatives::Transfer,
    };
    use futures_util::FutureExt;
    use tokio::sync::mpsc;

    use super::*;
    use crate::{
        link::{
            receiver::{CreditMode, ReceiverInner},
            state::{LinkFlowState, LinkFlowStateInner, LinkState},
            unsettled_store::Store,
            LinkRelay, Receiver, RecvError,
        },
        Payload,
    };

    type Value = Body<serde_amqp::Value>;
    const MESSAGE: &[u8] = &[0, 0x53, 0x75, 0xa0, 1, 7];

    struct Peer {
        relay: LinkRelay<crate::endpoint::OutputAttachment>,
        sent: mpsc::Receiver<LinkFrame>,
        outgoing: mpsc::Sender<LinkFrame>,
        next: u32,
        _session: mpsc::Receiver<crate::control::SessionControl>,
    }

    fn link(count: u32, room: usize) -> (Receiver, Peer) {
        let unsettled = Arc::new(Store::new(None, None).unwrap());
        let flow = Arc::new(LinkFlowState::receiver(LinkFlowStateInner {
            initial_delivery_count: count,
            delivery_count: count,
            link_credit: 0,
            prior_credit: 0,
            available: 0,
            drain: false,
            properties: None,
        }));
        let output = OutputAttachment::for_tests(0);
        let mut link = Receiver::builder()
            .name("credit")
            .source("source")
            .target("target")
            .create_link(
                unsettled.clone(),
                output.clone(),
                flow.clone(),
                Arc::new(OnceLock::new()),
                65532,
            );
        link.local_state = LinkState::Attached;
        let (session, _session) = mpsc::channel(8);
        let (outgoing, sent) = mpsc::channel(room);
        let (incoming, frames) = mpsc::channel(64);
        let receiver = Receiver {
            inner: ReceiverInner {
                link,
                buffer_size: 8,
                credit_mode: CreditMode::Manual,
                processed: Arc::new(AtomicU32::new(0)),
                auto_accept: false,
                session,
                outgoing: outgoing.clone().into(),
                incoming: frames,
                incomplete_transfer: None,
                self_close: None,
                incoming_recovery: Default::default(),
                receive_budget: super::super::receive_budget::ReceiveBudget::new(65536),
            },
        };
        let relay = LinkRelay::new_receiver(incoming, flow, unsettled, ReceiverSettleMode::First)
            .with_output_handle(output);
        let peer = Peer {
            relay,
            sent,
            outgoing,
            next: 0,
            _session,
        };
        (receiver, peer)
    }

    impl Peer {
        fn transfer(&mut self, first: bool) -> Transfer {
            let mut transfer: Transfer = serde_amqp::from_slice(&[
                0, 0x53, 0x14, 0xc0, 7, 4, 0x43, 0x43, 0xa0, 1, 0x55, 0x43,
            ])
            .unwrap();
            if first {
                self.next += 1;
                transfer.delivery_id = Some(self.next);
                transfer.delivery_tag = Some(self.next.to_be_bytes().to_vec().into());
            } else {
                transfer.delivery_id = None;
                transfer.delivery_tag = None;
                transfer.message_format = None;
            }
            transfer
        }
        async fn send(&mut self, transfer: Transfer, payload: &[u8]) {
            self.relay
                .on_incoming_transfer(transfer, Payload::copy_from_slice(payload), None)
                .await
                .unwrap();
        }
        async fn message(&mut self) {
            let transfer = self.transfer(true);
            self.send(transfer, MESSAGE).await;
        }
        fn flow(&mut self) -> LinkFlow {
            let LinkFrame::Flow(flow, _) = self.sent.try_recv().unwrap() else {
                panic!("a Flow");
            };
            assert!(!flow.drain);
            flow
        }
    }

    fn live(receiver: &Receiver) -> u32 {
        receiver
            .inner
            .link
            .flow_state
            .tickets
            .live
            .load(Ordering::Acquire)
    }

    fn refill(receiver: &mut Receiver, window: u32) -> bool {
        match receiver.credit_due(window).now_or_never() {
            Some(room) => receiver
                .refill_credit(room.unwrap(), window, || true)
                .unwrap(),
            None => false,
        }
    }

    #[tokio::test]
    async fn credit_and_held_deliveries_never_exceed_the_window() {
        for window in [1, 2, 7, 8] {
            let (mut receiver, mut peer) = link(u32::MAX - 2, 8);
            let mut held = Vec::new();
            let mut limit = u32::MAX - 2;
            let mut sent = 0;
            for round in 0..40u32 {
                let before = receiver.credit();
                let due = before + held.len() as u32 <= window / 2;
                assert_eq!(refill(&mut receiver, window), due, "{window} {round}");
                if due {
                    let flow = peer.flow();
                    let credit = flow.link_credit.unwrap();
                    assert_eq!(credit, window - held.len() as u32);
                    limit = flow.delivery_count.unwrap().wrapping_add(credit);
                }
                // The peer uses a part of what it has, and a part of that is
                // handed on.
                let credit = limit.wrapping_sub((u32::MAX - 2).wrapping_add(sent));
                for _ in 0..credit.min(round % 5) {
                    peer.message().await;
                    sent += 1;
                    let mut delivery = receiver.recv::<Value>().await.unwrap();
                    held.push(delivery.take_credit().unwrap());
                }
                assert!(receiver.credit() + live(&receiver) <= window);
                assert_eq!(live(&receiver), held.len() as u32);
                held.drain(..held.len().min(round as usize % 4));
            }
            assert!(sent > window * 4, "the link went on past the count's wrap");
        }
    }

    #[tokio::test]
    async fn every_delivery_returns_one_credit_when_it_is_let_go() {
        let (mut receiver, mut peer) = link(0, 8);
        assert!(refill(&mut receiver, 8));
        // Split over three transfers, it holds one credit until its message goes.
        for (first, part, more) in [
            (true, 0..2, true),
            (false, 2..4, true),
            (false, 4..6, false),
        ] {
            let mut transfer = peer.transfer(first);
            transfer.more = more;
            peer.send(transfer, &MESSAGE[part]).await;
            assert_eq!(live(&receiver), 1);
        }
        let delivery = receiver.recv::<Value>().await.unwrap();
        assert_eq!((receiver.credit(), live(&receiver)), (7, 1));
        drop(delivery);
        assert_eq!(live(&receiver), 0);

        // Aborted before and after the receiver saw its first part.
        for seen in [false, true] {
            let mut transfer = peer.transfer(true);
            transfer.more = true;
            peer.send(transfer, &MESSAGE[..3]).await;
            if seen {
                assert!(receiver.recv::<Value>().now_or_never().is_none());
            }
            assert_eq!(live(&receiver), 1);
            let mut transfer = peer.transfer(false);
            transfer.aborted = true;
            peer.send(transfer, &[]).await;
            assert!(receiver.recv::<Value>().now_or_never().is_none());
            assert_eq!(live(&receiver), 0);
        }
        // A message that cannot be read leaves the link usable.
        let transfer = peer.transfer(true);
        peer.send(transfer, &[0, 0x53, 0x75, 0xa0, 9, 7]).await;
        assert!(matches!(
            receiver.recv::<Value>().await,
            Err(RecvError::MessageDecode(_))
        ));
        assert_eq!((receiver.credit(), live(&receiver)), (4, 0));
        // So does one beyond the credit, which spent none.
        receiver.set_credit(0).await.unwrap();
        receiver.inner.link.flow_state.lock.write().prior_credit = 0;
        peer.message().await;
        assert_eq!(live(&receiver), 0);
        assert!(matches!(
            receiver.recv::<Value>().await,
            Err(RecvError::TransferLimitExceeded)
        ));
        // A queue dropped unread returns what it held.
        receiver.set_credit(2).await.unwrap();
        peer.message().await;
        let tickets = receiver.inner.link.flow_state.tickets.clone();
        assert_eq!(tickets.live.load(Ordering::Acquire), 1);
        drop(receiver);
        assert_eq!(tickets.live.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn a_refill_is_judged_again_when_its_room_arrives() {
        let (mut receiver, mut peer) = link(0, 1);
        let blocked = peer.outgoing.clone().reserve_owned().await.unwrap();
        let mut due = Box::pin(receiver.credit_due(4));
        assert!(futures_util::poll!(&mut due).is_pending(), "no room yet");
        drop(blocked);
        let room = due.await.unwrap();
        // The credit came from elsewhere meanwhile.
        receiver.inner.link.flow_state.lock.write().grant(3);
        assert!(!receiver.refill_credit(room, 4, || true).unwrap());
        assert!(peer.sent.try_recv().is_err());

        // The peer gives credit back by advancing its count.
        let mut due = Box::pin(receiver.credit_due(4));
        assert!(futures_util::poll!(&mut due).is_pending());
        let advanced = LinkFlow {
            delivery_count: Some(3),
            link_credit: Some(0),
            ..Default::default()
        };
        peer.relay.on_incoming_flow(advanced).await.unwrap();
        let room = due.await.unwrap();
        // A drain under way is not cut short.
        receiver.inner.link.flow_state.lock.write().drain = true;
        assert!(!receiver.refill_credit(room, 4, || true).unwrap());
        receiver.inner.link.flow_state.lock.write().drain = false;

        // Another attachment does not get this one's credit.
        let room = receiver.credit_due(4).await.unwrap();
        let original = receiver
            .inner
            .link
            .output_handle
            .replace(OutputAttachment::for_tests(0));
        assert!(!receiver.refill_credit(room, 4, || true).unwrap());
        receiver.inner.link.output_handle = original;
        assert!(peer.sent.try_recv().is_err());

        // Its owner may refuse, which it is asked once the held deliveries
        // are counted.
        let room = receiver.credit_due(4).await.unwrap();
        assert!(!receiver.refill_credit(room, 4, || false).unwrap());
        assert!(peer.sent.try_recv().is_err());

        let room = receiver.credit_due(4).await.unwrap();
        assert!(receiver.refill_credit(room, 4, || true).unwrap());
        let flow = peer.flow();
        assert_eq!((flow.delivery_count, flow.link_credit), (Some(3), Some(4)));

        // A session that stopped gives no room.
        receiver.inner.link.flow_state.lock.write().link_credit = 0;
        drop(peer.sent);
        assert!(receiver.credit_due(4).await.is_none());
    }
}
