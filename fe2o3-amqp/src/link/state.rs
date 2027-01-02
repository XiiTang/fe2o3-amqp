//! Link state and link flow state

use std::{
    marker::PhantomData,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use fe2o3_amqp_types::definitions::{Fields, SequenceNo};
use parking_lot::{Mutex, RwLock};

use crate::{
    endpoint::{LinkFlow, OutputHandle},
    util::ProducerState,
};

use super::{role, ReceiverTransferError, SenderFlowState};

/// Link state.
///
/// There is no official definition of the link state in the specification
#[derive(Debug)]
pub enum LinkState {
    /// The initial state after initialization
    Unattached,

    /// An attach frame has been sent
    AttachSent,

    /// An attach has been sent but with incomplete unsettled
    IncompleteAttachSent,

    /// An attach frame has been received
    AttachReceived,

    /// An attach frame has been received with incomplete unsettled
    IncompleteAttachReceived,

    /// The link is attached
    Attached,

    /// The two endpoints has exchanged Attach frames but at least one of them is incomplete
    IncompleteAttachExchanged,

    /// A non-closing detach frame has been sent
    DetachSent,

    /// The link is detached
    Detached,

    /// A closing detach frame has been sent
    CloseSent,

    /// The link is closed
    Closed,
}

#[derive(Debug)]
pub(crate) struct LinkFlowStateInner {
    pub initial_delivery_count: SequenceNo,
    pub delivery_count: SequenceNo, // SequenceNo = u32
    pub link_credit: u32,
    // Receiver only. Unspent credit that may still be in flight.
    pub prior_credit: u32,
    pub available: u32,
    pub drain: bool,
    pub properties: Option<Fields>,
}

impl LinkFlowStateInner {
    pub(crate) fn grant(&mut self, credit: u32) {
        self.prior_credit = self.prior_credit.max(self.link_credit);
        self.link_credit = credit;
    }

    fn remaining(&self) -> u32 {
        self.prior_credit.max(self.link_credit)
    }

    fn spend(&mut self, count: u32) {
        self.delivery_count = self.delivery_count.wrapping_add(count);
        self.link_credit = self.link_credit.saturating_sub(count);
        self.prior_credit = self.prior_credit.saturating_sub(count);
    }

    pub fn as_link_flow(
        &self,
        output_handle: OutputHandle,
        echo: bool,
        include_properties: bool,
    ) -> LinkFlow {
        let properties = if include_properties {
            self.properties.clone()
        } else {
            None
        };

        LinkFlow {
            handle: output_handle.into(),
            delivery_count: Some(self.delivery_count),
            link_credit: Some(self.link_credit),
            available: Some(self.available),
            drain: self.drain,
            echo,
            properties,
        }
    }
}

/// The Sender and Receiver handle link flow control differently
#[derive(Debug)]
pub(crate) struct LinkFlowState<R> {
    pub(crate) lock: RwLock<LinkFlowStateInner>,
    drain_reports: Mutex<DrainReports>,
    /// Receiver only. The deliveries whose spent credit is still held.
    pub(super) tickets: Arc<super::credit::Tickets>,
    role: PhantomData<R>,
}

/// Receiver only. The drains the peer finished and the link's queue.
#[derive(Debug, Default)]
struct DrainReports {
    /// The count of the untaken report that ends the queue.
    last: Option<Arc<AtomicU32>>,
    /// Drains finished while a delivery still lacks its last Transfer.
    held: u32,
}

/// How many drains the peer finished at this place in the link's queue.
#[derive(Debug)]
pub(crate) struct DrainReport(Arc<AtomicU32>);

impl DrainReport {
    pub(crate) fn take(self) -> u32 {
        self.0.swap(0, Ordering::AcqRel)
    }
}

impl Drop for DrainReport {
    fn drop(&mut self) {
        // A report dropped with its queue takes no later drain with it.
        self.0.store(0, Ordering::Release);
    }
}

impl<R> LinkFlowState<R> {
    pub(crate) fn new(inner: LinkFlowStateInner) -> Self {
        Self {
            lock: RwLock::new(inner),
            drain_reports: Mutex::default(),
            tickets: Arc::default(),
            role: PhantomData,
        }
    }
}

impl LinkFlowState<role::SenderMarker> {
    pub(crate) fn sender(inner: LinkFlowStateInner) -> Self {
        Self::new(inner)
    }
}

impl LinkFlowState<role::ReceiverMarker> {
    pub(crate) fn receiver(inner: LinkFlowStateInner) -> Self {
        Self::new(inner)
    }
}

impl LinkFlowState<role::SenderMarker> {
    /// Handles incoming Flow frame
    ///
    /// If an echo (reply with the local flow state) is requested, return an `Ok(Some(Flow))`,
    /// otherwise, return a `Ok(None)`
    #[inline]
    pub(crate) fn on_incoming_flow(
        &self,
        flow: LinkFlow,
        output_handle: OutputHandle,
    ) -> Option<LinkFlow> {
        let mut state = self.lock.write();

        // delivery count
        //
        // ...
        // Only the sender MAY independently modify this field.

        // link credit
        //
        // ...
        // This means that the sender’s link-credit variable
        // MUST be set according to this formula when flow information is given by the
        // receiver:
        // link-credit_snd := delivery-count_rcv + link-credit_rcv - delivery-count_snd.
        let delivery_count_rcv = flow.delivery_count.unwrap_or(
            // In the event that the receiver does not yet know the delivery-count,
            // i.e., delivery-count_rcv is unspecified, the sender MUST assume that
            // the delivery-count_rcv is the first delivery-count_snd sent from sender
            // to receiver, i.e., the delivery-count_snd specified in the flow state
            // carried by the initial attach frame from the sender to the receiver.
            state.initial_delivery_count,
        );

        if let Some(link_credit_rcv) = flow.link_credit {
            let outstanding = state.delivery_count.wrapping_sub(delivery_count_rcv);
            state.link_credit = link_credit_rcv.saturating_sub(outstanding);
        }

        // available
        //
        // The available variable is controlled by the sender, and indicates to the receiver,
        // that the sender could make use of the indicated amount of link-credit. Only the
        // sender can indepen- dently modify this field.

        // The drain flag indicates how the sender SHOULD behave when insufficient messages
        // are available to consume the current link-credit. If set, the sender will (after
        // sending all available messages) advance the delivery-count as much as possible,
        // consuming all link-credit, and send the flow state to the receiver. Only the
        // receiver can independently modify this field. The sender’s value is always the
        // last known value indicated by the receiver.
        state.drain = flow.drain;
        if flow.drain {
            state.delivery_count = state.delivery_count.wrapping_add(state.link_credit);
            state.link_credit = 0;

            return Some(state.as_link_flow(output_handle, false, false));
        }

        match flow.echo {
            // Should avoid constant ping-pong
            true => Some(state.as_link_flow(output_handle, false, false)),
            false => None,
        }
    }
}

impl LinkFlowState<role::ReceiverMarker> {
    /// The answer to an echo, and whether this Flow finishes a requested drain.
    #[inline]
    pub(crate) fn on_incoming_flow(
        &self,
        flow: LinkFlow,
        output_handle: OutputHandle,
    ) -> (Option<LinkFlow>, bool) {
        let mut state = self.lock.write();

        // delivery count
        //
        // The receiver’s value is calculated based on the last known
        // value from the sender and any subsequent messages received on the link. Note that,
        // despite its name, the delivery-count is not a count but a sequence number
        // initialized at an arbitrary point by the sender.
        let answers_drain =
            state.drain && flow.drain && flow.link_credit.map_or(true, |credit| credit == 0);
        if let Some(delivery_count) = flow.delivery_count {
            // Transfers already relayed count toward the sender's advance.
            let advance = delivery_count.wrapping_sub(state.delivery_count);
            // Serial numbers cannot order an advance of half their range or
            // more. A drain ends at a delivery-limit this receiver granted, so
            // there an advance of exactly that much is the answer.
            let at_limit =
                answers_drain && (advance == state.link_credit || advance == state.prior_credit);
            if advance < (1 << 31) || at_limit {
                let spent = advance.min(state.remaining());
                state.spend(spent);
                self.tickets.changed();
            }
        }

        // link credit
        //
        // Only the receiver can independently choose a value for this field. The sender’s
        // value MUST always be maintained in such a way as to match the delivery-limit
        // identified by the receiver.

        // available
        //
        // The receiver’s value is calculated
        // based on the last known value from the sender and any subsequent incoming
        // messages received. The sender MAY transfer messages even if the available variable
        // is zero. If this happens, the receiver MUST maintain a floor of zero in its
        // calculation of the value of available.
        if let Some(available) = flow.available {
            state.available = available;
        }

        // drain
        //
        // The drain flag indicates how the sender SHOULD behave when insufficient messages
        // are available to consume the current link-credit. If set, the sender will (after
        // sending all available messages) advance the delivery-count as much as possible,
        // consuming all link-credit, and send the flow state to the receiver. Only the
        // receiver can independently modify this field. The sender’s value is always the
        // last known value indicated by the receiver.
        let drained = answers_drain && state.link_credit == 0;
        if drained {
            // One request has one report, and the next drain sends a new Flow.
            state.drain = false;
        }

        let echo = match flow.echo {
            true => Some(state.as_link_flow(output_handle, false, false)),
            false => None,
        };
        (echo, drained)
    }
}

impl<R> LinkFlowState<R> {
    pub fn link_credit(&self) -> u32 {
        self.lock.read().link_credit
    }

    pub fn drain(&self) -> bool {
        self.lock.read().drain
    }

    pub fn initial_delivery_count(&self) -> SequenceNo {
        self.lock.read().initial_delivery_count
    }

    /// This is async because it is protected behind an async RwLock
    pub fn properties(&self) -> Option<Fields> {
        self.lock.read().properties.clone()
    }
}

impl LinkFlowState<role::ReceiverMarker> {
    pub(crate) fn initialize_count(&self, count: Option<u32>) {
        // The Attach consumer diagnoses a missing count.
        if let Some(count) = count {
            let mut state = self.lock.write();
            state.prior_credit = 0;
            state.initial_delivery_count = count;
            state.delivery_count = count;
            // A delivery the previous attachment left open takes them with it.
            self.drain_reports.lock().held = 0;
        }
    }

    /// Keep a finished drain until the queue may report it.
    pub(crate) fn hold_drain(&self) {
        let mut reports = self.drain_reports.lock();
        reports.held = reports.held.saturating_add(1);
    }

    /// The report to queue once no delivery lacks its last Transfer. None when
    /// no drain finished, or when it joined the report that still ends the queue.
    pub(crate) fn report_drains(&self) -> Option<DrainReport> {
        let mut reports = self.drain_reports.lock();
        let held = std::mem::take(&mut reports.held);
        if held == 0 {
            return None;
        }
        let joined = reports.last.as_ref().is_some_and(|count| {
            count
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    (count != 0).then(|| count.saturating_add(held))
                })
                .is_ok()
        });
        if joined {
            return None;
        }
        let count = Arc::new(AtomicU32::new(held));
        reports.last = Some(count.clone());
        Some(DrainReport(count))
    }

    /// A Transfer enters the queue, so a later drain needs a report behind it.
    pub(crate) fn follow_with_transfer(&self) {
        self.drain_reports.lock().last = None;
    }

    /// Consume one link credit if available. Returns an error if there is
    /// not enough link credit
    pub fn consume(&self) -> Result<super::credit::CreditTicket, ReceiverTransferError> {
        let mut state = self.lock.write();
        if state.remaining() == 0 {
            Err(ReceiverTransferError::TransferLimitExceeded)
        } else {
            state.spend(1);
            // Under the lock, so nobody sees the credit gone and no ticket.
            Ok(self.tickets.issue())
        }
    }
}

impl ProducerState for Arc<LinkFlowState<role::SenderMarker>> {
    type Item = (LinkFlow, OutputHandle);
    // If echo is requested, a Some(LinkFlow) will be returned
    type Outcome = Option<LinkFlow>;

    #[inline]
    fn update_state(&mut self, (flow, output_handle): Self::Item) -> Self::Outcome {
        self.on_incoming_flow(flow, output_handle)
    }
}

struct InsufficientCredit {}

impl SenderFlowState {
    /// Waits until the link has `count` credit, taking none. `observer` hears
    /// of a wait from the check that found too little credit, and of its end.
    pub(crate) async fn credit_ready(&self, count: u32, observer: Option<&super::SendObserver>) {
        let mut waiting = false;
        let report = |progress| {
            if let Some(observer) = observer {
                observer.report(progress);
            }
        };
        loop {
            let notified = self.notifier.notified();
            tokio::pin!(notified);
            // Registered before the check, so a flow between the two wakes it.
            notified.as_mut().enable();
            let ready = self.state().lock.read().link_credit >= count;
            if ready {
                if waiting {
                    report(super::SendProgress::CreditReady);
                }
                return;
            }
            if !std::mem::replace(&mut waiting, true) {
                report(super::SendProgress::CreditWait);
            }
            notified.await;
        }
    }

    /// Takes `count` credit if the link has it: advances the delivery-count
    /// and returns the delivery tag the credit gives.
    pub(crate) fn try_consume(&self, count: u32) -> Option<[u8; 4]> {
        consume_link_credit(&self.state().lock, count).ok()
    }
}

fn consume_link_credit(
    lock: &RwLock<LinkFlowStateInner>,
    count: u32,
) -> Result<[u8; 4], InsufficientCredit> {
    let mut state = lock.write();

    if state.link_credit < count {
        Err(InsufficientCredit {})
    } else {
        let tag = state.delivery_count.to_be_bytes();
        state.delivery_count = state.delivery_count.wrapping_add(count);
        state.link_credit = state.link_credit.saturating_sub(count);
        Ok(tag)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use futures_util::poll;
    use tokio::{sync::Notify, time::timeout};

    use crate::{
        endpoint::{LinkFlow, OutputHandle},
        link::{
            role,
            state::{LinkFlowState, LinkFlowStateInner},
            SenderFlowState,
        },
        util::{Consumer, Produce, Producer},
    };

    macro_rules! assert_pending {
        ($fut:expr) => {
            let fut = Box::pin($fut);
            let poll = poll!(fut);
            assert!(poll.is_pending());
        };
    }

    macro_rules! assert_ready {
        ($fut:expr) => {
            let fut = Box::pin($fut);
            let poll = poll!(fut);
            assert!(poll.is_ready());
        };
    }

    #[test]
    fn lowered_credit_keeps_only_the_unspent_limit() {
        let flow = LinkFlowState::receiver(LinkFlowStateInner {
            initial_delivery_count: u32::MAX,
            delivery_count: u32::MAX,
            link_credit: 3,
            prior_credit: 0,
            available: 0,
            drain: false,
            properties: None,
        });
        flow.lock.write().grant(1);
        flow.consume().unwrap();
        assert_eq!(flow.link_credit(), 0);
        flow.lock.write().grant(0);
        flow.consume().unwrap();
        flow.consume().unwrap();
        assert_eq!(flow.lock.read().delivery_count, 2);
        assert!(flow.consume().is_err());
    }

    #[test]
    fn a_drain_answer_at_the_granted_limit_completes_at_any_credit() {
        use crate::endpoint::{LinkFlow, OutputHandle};
        for start in [0, 7, u32::MAX] {
            for credit in [1, (1 << 31) - 1, 1 << 31, (1 << 31) + 1, u32::MAX] {
                let state = |draining| {
                    let flow = LinkFlowState::receiver(LinkFlowStateInner {
                        initial_delivery_count: start,
                        delivery_count: start,
                        link_credit: credit,
                        prior_credit: 0,
                        available: 0,
                        drain: draining,
                        properties: None,
                    });
                    move |advance: u32, drain| {
                        let answer = LinkFlow {
                            delivery_count: Some(start.wrapping_add(advance)),
                            link_credit: Some(0),
                            drain,
                            ..Default::default()
                        };
                        let drained = flow.on_incoming_flow(answer, OutputHandle(0)).1;
                        (drained, flow.link_credit())
                    }
                };
                assert_eq!(state(true)(credit, true), (true, 0), "{start}/{credit}");
                // A part of the credit leaves the rest, or changes nothing when
                // serial numbers cannot tell it from an older count.
                let partial = credit - 1;
                let left = if partial < 1 << 31 { 1 } else { credit };
                assert_eq!(state(true)(partial, true), (false, left));
                // An older count and a Flow that answers no drain keep the
                // ordinary serial comparison.
                if credit < u32::MAX - 1 {
                    assert_eq!(state(true)(u32::MAX - 1, true), (false, credit));
                }
                let left = if credit < 1 << 31 { 0 } else { credit };
                assert_eq!(state(true)(credit, false), (false, left));
                assert_eq!(state(false)(credit, true), (false, left));
            }
        }
    }

    #[test]
    fn a_drain_answer_at_an_earlier_larger_limit_completes() {
        use crate::endpoint::{LinkFlow, OutputHandle};
        let flow = LinkFlowState::receiver(LinkFlowStateInner {
            initial_delivery_count: 0,
            delivery_count: 0,
            link_credit: 1 << 31,
            prior_credit: 0,
            available: 0,
            drain: false,
            properties: None,
        });
        flow.lock.write().grant(5);
        flow.lock.write().drain = true;
        let answer = LinkFlow {
            delivery_count: Some(1 << 31),
            link_credit: Some(0),
            drain: true,
            ..Default::default()
        };
        assert!(flow.on_incoming_flow(answer, OutputHandle(0)).1);
        assert!(flow.consume().is_err());
    }

    /// Waits for one credit and takes it.
    async fn consume(consumer: &SenderFlowState) -> [u8; 4] {
        loop {
            consumer.credit_ready(1, None).await;
            if let Some(tag) = consumer.try_consume(1) {
                return tag;
            }
        }
    }

    fn create_sender_flow_state_producer_and_consumer() -> (
        Producer<Arc<LinkFlowState<role::SenderMarker>>>,
        SenderFlowState,
    ) {
        let flow_state_inner = LinkFlowStateInner {
            prior_credit: 0,
            initial_delivery_count: 0,
            delivery_count: 0,
            link_credit: 0,
            available: 0,
            drain: false,
            properties: None,
        };
        let flow_state = Arc::new(LinkFlowState::sender(flow_state_inner));
        let notifier = Arc::new(Notify::new());
        let producer = Producer::new(notifier.clone(), flow_state.clone());
        let consumer = Consumer::new(notifier, flow_state);
        (producer, consumer)
    }

    #[tokio::test]
    async fn sender_credit_wraps_and_subtracts_outstanding_deliveries() {
        let (mut producer, consumer) = create_sender_flow_state_producer_and_consumer();
        let mut count = 0u32;
        for grant in [i32::MAX as u32, i32::MAX as u32, 1] {
            producer
                .produce((
                    LinkFlow {
                        delivery_count: Some(count),
                        link_credit: Some(grant),
                        drain: true,
                        ..Default::default()
                    },
                    OutputHandle(0),
                ))
                .await;
            count = count.wrapping_add(grant);
            assert_eq!(consumer.try_consume(1), None);
        }
        for (reported, grant, expected) in
            [(count, 1, Some(count.to_be_bytes())), (count - 1, 1, None)]
        {
            producer
                .produce((
                    LinkFlow {
                        delivery_count: Some(reported),
                        link_credit: Some(grant),
                        ..Default::default()
                    },
                    OutputHandle(0),
                ))
                .await;
            assert_eq!(consumer.try_consume(1), expected);
            assert_eq!(consumer.try_consume(1), None);
        }
    }

    #[tokio::test]
    async fn test_sender_flow_state_producer_and_consumer() {
        let (mut producer, consumer) = create_sender_flow_state_producer_and_consumer();

        // .await on notify
        assert_pending!(consume(&consumer));

        // .await after notify with zero credit
        let item = (LinkFlow::default(), OutputHandle(0));
        producer.produce(item).await;
        assert_pending!(consume(&consumer));

        // .await after notify with non-zero credit
        let link_flow = LinkFlow {
            link_credit: Some(2),
            ..Default::default()
        };
        let item = (link_flow, OutputHandle(0));
        producer.produce(item).await;
        assert_ready!(consume(&consumer));
        assert_ready!(consume(&consumer));

        // All credits have been consumed already
        assert_pending!(consume(&consumer));
    }

    #[tokio::test]
    async fn test_spawned_flow_state_producer_and_consumer() {
        let (mut producer, consumer) = create_sender_flow_state_producer_and_consumer();

        let handle = tokio::spawn(async move { consume(&consumer).await });
        let mut fut = Box::pin(handle);
        assert_pending!(&mut fut);

        // .await after notify with non-zero credit
        let link_flow = LinkFlow {
            link_credit: Some(1),
            ..Default::default()
        };
        let item = (link_flow, OutputHandle(0));
        producer.produce(item).await;

        let wait = timeout(Duration::from_millis(500), fut).await;
        assert!(wait.is_ok());
    }

    #[tokio::test]
    async fn test_drop_consume_fut_before_produce() {
        let (mut producer, consumer) = create_sender_flow_state_producer_and_consumer();

        // Drop before notify
        let fut = consume(&consumer);
        let mut pinned = Box::pin(fut);
        assert!(poll!(&mut pinned).is_pending());
        drop(pinned);

        // .await after notify with non-zero credit
        let link_flow = LinkFlow {
            link_credit: Some(2),
            ..Default::default()
        };
        let item = (link_flow, OutputHandle(0));
        producer.produce(item).await;

        // If it is not cancel safe, we cannot consume all 2 credits
        assert_ready!(consume(&consumer));
        assert_ready!(consume(&consumer));

        // All credits have been consumed already
        assert_pending!(consume(&consumer));
    }

    #[tokio::test]
    async fn test_drop_consume_fut_after_produce() {
        let (mut producer, consumer) = create_sender_flow_state_producer_and_consumer();

        // Drop before notify
        let fut = consume(&consumer);
        let mut pinned = Box::pin(fut);
        assert!(poll!(&mut pinned).is_pending());

        // .await after notify with non-zero credit
        let link_flow = LinkFlow {
            link_credit: Some(2),
            ..Default::default()
        };
        let item = (link_flow, OutputHandle(0));
        producer.produce(item).await;

        drop(pinned);

        // If it is not cancel safe, we cannot consume all 2 credits
        assert_ready!(consume(&consumer));
        assert_ready!(consume(&consumer));

        // All credits have been consumed already
        assert_pending!(consume(&consumer));
    }
}
