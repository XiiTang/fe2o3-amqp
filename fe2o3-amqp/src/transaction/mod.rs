//! Transaction
//!
//! > For every transactional interaction, one container acts as the transactional resource, and the
//! > other container acts as the transaction controller. The transactional resource performs
//! > transactional work as requested by the transaction controller.
//!
//! # Controller side
//!
//! Please see [`Controller`], [`Transaction`], and [`OwnedTransaction`], as well as the
//! [`TransactionBase`], [`TransactionDischarge`], [`TransactionPosting`],
//! [`TransactionRetirement`], and [`TransactionAcquisition`] traits that define the
//! transactional operations.
//!
//! # Resource side
//!
//! Accepting incoming control links is currently only supported on the listerner side.
//!
//! By default, the session will not accept remotely initiated control links even with both
//! `"acceptor"` and `"transaction"` features enabled. In order to allow remotely initiated control
//! links and thus allow remotely declared transactions, the user needs to assign a `ControlLinkAcceptor`
//! to a session acceptor.
//!
//! ```rust
//! use fe2o3_amqp::acceptor::SessionAcceptor;
//! use fe2o3_amqp::transaction::coordinator::ControlLinkAcceptor;
//!
//! let session_acceptor = SessionAcceptor::builder()
//!     .control_link_acceptor(ControlLinkAcceptor::default())
//!     .build();
//! ```
//!

use std::future::Future;

use crate::{
    endpoint::ReceiverLink,
    link::{
        delivery::{DeliveryFut, DeliveryInfo},
        DispositionError, FlowError,
    },
    Receiver, Sendable, Sender,
};

use fe2o3_amqp_types::{
    definitions::{self, Fields, SequenceNo},
    messaging::{Accepted, DeliveryState, Modified, Outcome, Rejected, Released, SerializableBody},
    primitives::Symbol,
    transaction::{Declared, TransactionId, TransactionalState},
};

pub(crate) const TXN_ID_KEY: &str = "txn-id";

mod controller;
pub use controller::*;

mod error;
pub use error::*;
use serde_amqp::Value;

mod acquisition;
pub use acquisition::*;

use controller::ControlLink;

mod owned;
pub use owned::*;

cfg_acceptor! {
    pub(crate) mod control_link_frame;
    pub mod coordinator;
    pub mod frame;
    pub mod manager;
    pub mod session;
}

/// The base trait for transactions, providing access to the transaction identifier.
///
/// All other transaction traits extend this trait so that they can access the `txn-id`
/// of the transaction they operate on.
pub trait TransactionBase {
    /// Get the `txn-id` of the transaction
    fn txn_id(&self) -> &TransactionId;
}

/// Trait for generics for TxnAcquisition
pub trait TransactionDischarge: Sized {
    /// Errors with discharging
    type Error: Send;

    /// Whether the transaction is already discharged
    fn is_discharged(&self) -> bool;

    /// Discharge the transaction
    fn discharge(&mut self, fail: bool) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Rollback the transaction
    ///
    /// This will send a [`Discharge`] with the `fail` field set to true
    ///
    /// If the coordinator is unable to complete the discharge, the coordinator MUST convey the
    /// error to the controller as a transaction-error
    fn rollback(mut self) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        Self: Send,
    {
        async move { self.discharge(true).await }
    }

    /// Commit the transaction
    ///
    /// This will send a [`Discharge`] with the `fail` field set to false.
    ///
    /// If the coordinator is unable to complete the discharge, the coordinator MUST convey the
    /// error to the controller as a transaction-error
    fn commit(mut self) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        Self: Send,
    {
        async move { self.discharge(false).await }
    }
}

/// Retiring a transaction
pub trait TransactionRetirement: TransactionBase {
    /// Error with retirement
    type RetireError: Send + From<DispositionError>;

    /// Associate an outcome with a transaction
    ///
    /// The delivery itself need not be associated with the same transaction as the outcome, or
    /// indeed with any transaction at all. However, the delivery MUST NOT be associated with a
    /// different non-discharged transaction than the outcome. If this happens then the control link
    /// MUST be terminated with a transaction-rollback error.
    fn retire<T>(
        &self,
        recver: &mut Receiver,
        delivery: T,
        outcome: Outcome,
    ) -> impl Future<Output = Result<(), Self::RetireError>> + Send
    where
        T: Into<DeliveryInfo> + Send,
        Self: Sync,
    {
        async move {
            let txn_state = TransactionalState {
                txn_id: self.txn_id().clone(),
                outcome: Some(outcome),
            };
            let state = DeliveryState::TransactionalState(txn_state);
            recver.inner.dispose(delivery, None, state).await?;
            Ok(())
        }
    }

    /// Associate an Accepted outcome with a transaction
    fn accept<T>(
        &self,
        recver: &mut Receiver,
        delivery: T,
    ) -> impl Future<Output = Result<(), Self::RetireError>> + Send
    where
        T: Into<DeliveryInfo> + Send,
        Self: Sync,
    {
        async move {
            let outcome = Outcome::Accepted(Accepted {});
            self.retire(recver, delivery, outcome).await
        }
    }

    /// Associate a Rejected outcome with a transaction
    fn reject<T>(
        &self,
        recver: &mut Receiver,
        delivery: T,
        error: Option<definitions::Error>,
    ) -> impl Future<Output = Result<(), Self::RetireError>> + Send
    where
        T: Into<DeliveryInfo> + Send,
        Self: Sync,
    {
        async move {
            let outcome = Outcome::Rejected(Rejected { error });
            self.retire(recver, delivery, outcome).await
        }
    }

    /// Associate a Released outcome with a transaction
    fn release<T>(
        &self,
        recver: &mut Receiver,
        delivery: T,
    ) -> impl Future<Output = Result<(), Self::RetireError>> + Send
    where
        T: Into<DeliveryInfo> + Send,
        Self: Sync,
    {
        async move {
            let outcome = Outcome::Released(Released {});
            self.retire(recver, delivery, outcome).await
        }
    }

    /// Associate a Modified outcome with a transaction
    fn modify<T>(
        &self,
        recver: &mut Receiver,
        delivery: T,
        modified: Modified,
    ) -> impl Future<Output = Result<(), Self::RetireError>> + Send
    where
        T: Into<DeliveryInfo> + Send,
        Self: Sync,
    {
        async move {
            let outcome = Outcome::Modified(modified);
            self.retire(recver, delivery, outcome).await
        }
    }
}

/// The aggregate trait for all transactional operations.
///
/// A type that implements this trait supports transactional posting, retirement, acquisition,
/// and discharging.
pub trait TransactionExt:
    TransactionBase
    + TransactionDischarge
    + TransactionPosting
    + TransactionAcquisition
    + TransactionRetirement
{
}

/// Transactional posting (AMQP 1.0 §4.4.4)
///
/// Posting transactional work associates an outgoing transfer with a transaction by setting the
/// state of the transfer to a `transactional-state` carrying the transaction identifier. The
/// resource will route the message upon the successful discharge (commit) of the transaction.
pub trait TransactionPosting: TransactionBase {
    /// Post a ref of transactional work and wait for the acknowledgement.
    fn post_batchable_ref<T: SerializableBody + Sync>(
        &self,
        sender: &mut Sender,
        sendable: &Sendable<T>,
    ) -> impl Future<Output = Result<DeliveryFut<Result<Outcome, PostError>>, PostError>> + Send
    where
        Self: Sync,
    {
        async move { post_ref_inner(self.txn_id(), sender, sendable, true).await }
    }

    /// Post a ref of transactional work
    fn post_ref<T: SerializableBody + Sync>(
        &self,
        sender: &mut Sender,
        sendable: &Sendable<T>,
    ) -> impl Future<Output = Result<Outcome, PostError>> + Send
    where
        Self: Sync,
    {
        async move {
            post_ref_inner(self.txn_id(), sender, sendable, false)
                .await?
                .await
        }
    }

    /// Post a transactional work without waiting for the acknowledgement.
    ///
    /// This will set the `batchable` field of the `Transfer` performative to true.
    fn post_batchable<T: SerializableBody + Send>(
        &self,
        sender: &mut Sender,
        sendable: impl Into<Sendable<T>>,
    ) -> impl Future<Output = Result<DeliveryFut<Result<Outcome, PostError>>, PostError>> + Send
    where
        Self: Sync,
    {
        let sendable = sendable.into();
        async move { post_inner(self.txn_id(), sender, sendable, true).await }
    }

    /// Post an already encoded AMQP message, retaining the provided backing
    /// through the native queue and unsettled Store.
    fn post_encoded_batchable(
        &self,
        sender: &mut Sender,
        payload: bytes::Bytes,
        message_format: fe2o3_amqp_types::definitions::MessageFormat,
        settled: Option<bool>,
    ) -> impl Future<Output = Result<DeliveryFut<Result<Outcome, PostError>>, PostError>> + Send
    where
        Self: Sync,
    {
        async move {
            let state = posting_state(self.txn_id());
            let settlement = sender
                .inner
                .send_payload::<PostError>(payload, message_format, settled, Some(state), true)
                .await?;
            Ok(DeliveryFut::new(
                settlement,
                sender.inner.link.session_stop_reason.clone(),
            ).for_post(self.txn_id()))
        }
    }

    /// Post a transactional work
    fn post<T: SerializableBody + Send>(
        &self,
        sender: &mut Sender,
        sendable: impl Into<Sendable<T>>,
    ) -> impl Future<Output = Result<Outcome, PostError>> + Send
    where
        Self: Sync,
    {
        let sendable = sendable.into();
        async move {
            let fut = post_inner(self.txn_id(), sender, sendable, false).await?;

            // On receiving a non-settled delivery associated with a live transaction, the
            // transactional resource MUST inform the controller of the presumptive terminal
            // outcome before it can successfully discharge the transaction. That is, the resource
            // MUST send a disposition performative which covers the posted transfer with the state
            // of the delivery being a transactional-state with the correct transaction identified,
            // and a terminal outcome. This informs the controller of the outcome that will be in
            // effect at the point that the transaction is successfully discharged.
            fut.await
        }
    }
}

fn posting_state(txn_id: &TransactionId) -> DeliveryState {
    DeliveryState::TransactionalState(TransactionalState {
        txn_id: txn_id.clone(),
        outcome: None,
    })
}

/// Send a transactional posting with the given `batchable` flag.
///
/// If the transaction controller wishes to associate an outgoing transfer with a transaction, it
/// MUST set the state of the transfer with a transactional-state carrying the appropriate
/// transaction identifier. Note that if the delivery is split across several transfer frames then
/// all frames MUST be explicitly associated with the same transaction.
#[inline]
async fn post_inner<T>(
    txn_id: &TransactionId,
    sender: &mut Sender,
    sendable: Sendable<T>,
    batchable: bool,
) -> Result<DeliveryFut<Result<Outcome, PostError>>, PostError>
where
    T: SerializableBody + Send,
{
    let state = posting_state(txn_id);
    let settlement = sender
        .inner
        .send_with_state::<T, PostError>(sendable, Some(state), batchable)
        .await?;

    Ok(DeliveryFut::new(
        settlement,
        sender.inner.link.session_stop_reason.clone(),
    ).for_post(txn_id))
}

/// Send a ref of transactional posting with the given `batchable` flag.
///
/// If the transaction controller wishes to associate an outgoing transfer with a transaction, it
/// MUST set the state of the transfer with a transactional-state carrying the appropriate
/// transaction identifier. Note that if the delivery is split across several transfer frames then
/// all frames MUST be explicitly associated with the same transaction.
#[inline]
async fn post_ref_inner<T>(
    txn_id: &TransactionId,
    sender: &mut Sender,
    sendable: &Sendable<T>,
    batchable: bool,
) -> Result<DeliveryFut<Result<Outcome, PostError>>, PostError>
where
    T: SerializableBody + Sync,
{
    let state = posting_state(txn_id);
    let settlement = sender
        .inner
        .send_ref_with_state::<T, PostError>(sendable, Some(state), batchable)
        .await?;

    Ok(DeliveryFut::new(
        settlement,
        sender.inner.link.session_stop_reason.clone(),
    ).for_post(txn_id))
}

/// Transactional acquisition (AMQP 1.0 §4.4.3)
///
/// Transactionally acquiring work causes the resource to acquire (deliver) messages
/// transactionally, i.e. the deliveries are tagged with a `transactional-state` carrying the
/// transaction identifier, and are only retired from the resource upon the successful discharge
/// of the transaction.
pub trait TransactionAcquisition:
    Sized + TransactionBase + TransactionDischarge + TransactionRetirement + Send + Sync
{
    /// Acquire a transactional work
    ///
    /// This will set the `txn-id` property in the link's flow and send a flow frame with the
    /// given credit. The returned [`TxnAcquisition`] can be used to receive and retire the
    /// acquired deliveries.
    fn acquire<'r>(
        self,
        recver: &'r mut Receiver,
        credit: SequenceNo,
    ) -> impl Future<Output = Result<TxnAcquisition<'r, Self>, FlowError>> + Send {
        async move {
            let value = Value::Binary(self.txn_id().clone());
            {
                let mut writer = recver.inner.link.flow_state.lock.write();
                match &mut writer.properties {
                    Some(fields) => {
                        if fields.contains_key(TXN_ID_KEY) {
                            return Err(FlowError::IllegalState);
                        }

                        fields.insert(Symbol::from(TXN_ID_KEY), value);
                    }
                    None => {
                        let mut fields = Fields::new();
                        fields.insert(Symbol::from(TXN_ID_KEY), value);
                    }
                }
            }

            match recver
                .inner
                .link
                .send_flow(&recver.inner.outgoing, Some(credit), None, false, false)
                .await
            {
                Ok(_) => Ok(TxnAcquisition { txn: self, recver }),
                Err(error) => {
                    let mut writer = recver.inner.link.flow_state.lock.write();
                    if let Some(fields) = &mut writer.properties {
                        fields.swap_remove(TXN_ID_KEY);
                    }
                    Err(error)
                }
            }
        }
    }
}

/// A transaction scope for the client side
///
/// [`Transaction`] holds a reference to a [`Controller`], which thus allow reusing the same
/// control link for declaring and discharging of multiple transactions. [`OwnedTransaction`]
/// is an alternative that holds the ownership of a control link.
///
/// # Examples
///
/// Please note that only transactional posting has been tested.
///
/// ## Transactional posting
///
/// ```rust,ignore
/// use fe2o3_amqp::transaction::{
///     Controller, Transaction, TransactionDischarge, TransactionPosting,
/// };
///
/// let controller = Controller::attach(&mut session, "controller").await.unwrap();
/// let mut sender = Sender::attach(&mut session, "rust-sender-link-1", "q1")
///     .await
///     .unwrap();
///
/// // Commit
/// let mut txn = Transaction::declare(&controller, None).await.unwrap();
/// txn.post(&mut sender, "hello").await.unwrap();
/// txn.post(&mut sender, "world").await.unwrap();
/// txn.commit().await.unwrap();
///
/// // Rollback
/// let mut txn = Transaction::declare(&controller, None).await.unwrap();
/// txn.post(&mut sender, "foo").await.unwrap();
/// txn.rollback().await.unwrap();
///
/// controller.close().await.unwrap();
/// sender.close().await.unwrap();
/// ```
///
/// ## Transactional retirement
///
/// ```rust,ignore
/// use fe2o3_amqp::transaction::{
///     Controller, Transaction, TransactionDischarge, TransactionRetirement,
/// };
///
/// let controller = Controller::attach(&mut session, "controller").await.unwrap();
/// let mut receiver = Receiver::attach(&mut session, "rust-recver-1", "q1")
///     .await
///     .unwrap();
///
/// let delivery: Delivery<Value> = receiver.recv().await.unwrap();
///
/// // Transactionally retiring
/// let mut txn = Transaction::declare(&controller, None).await.unwrap();
/// txn.accept(&mut receiver, &delivery).await.unwrap();
/// txn.commit().await.unwrap();
///
/// controller.close().await.unwrap();
/// receiver.close().await.unwrap();
/// ```
///
/// ## Transactional acquisition
///
/// Please note that this is not supported on the resource side yet.
///
/// ```rust,ignore
/// use fe2o3_amqp::transaction::{
///     Controller, Transaction, TransactionAcquisition, TransactionRetirement,
/// };
///
/// let controller = Controller::attach(&mut session, "controller").await.unwrap();
/// let mut receiver = Receiver::attach(&mut session, "rust-recver-1", "q1")
///     .await
///     .unwrap();
///
/// // Transactionally acquiring
/// let mut txn = Transaction::declare(&controller, None).await.unwrap();
/// let mut txn_acq = txn.acquire(&mut receiver, 2).await.unwrap();
/// let delivery1: Delivery<Value> = txn_acq.recv().await.unwrap();
/// let delivery2: Delivery<Value> = txn_acq.recv().await.unwrap();
/// txn_acq.accept(&delivery1).await.unwrap();
/// txn_acq.accept(&delivery2).await.unwrap();
/// txn_acq.commit().await.unwrap();
///
/// controller.close().await.unwrap();
/// receiver.close().await.unwrap();
/// ```
#[derive(Debug)]
pub struct Transaction<'t> {
    controller: &'t Controller,
    declared: Declared,
    is_discharged: bool,
    discharge_started: bool,
}

impl<'t> TransactionDischarge for Transaction<'t> {
    type Error = ControllerSendError;

    fn is_discharged(&self) -> bool {
        self.is_discharged
    }

    async fn discharge(&mut self, fail: bool) -> Result<(), Self::Error> {
        if !self.is_discharged {
            if self.discharge_started {
                return Err(ControllerSendError::DischargeOutcomeUnknown);
            }
            self.discharge_started = true;
            let mut inner = self.controller.inner.lock().await;
            discharge_on_link(
                inner.as_mut().expect("borrowed controller"),
                self.declared.txn_id.clone(),
                fail,
            )
            .await?;
            self.is_discharged = true;
        }
        Ok(())
    }
}

impl TransactionBase for Transaction<'_> {
    fn txn_id(&self) -> &TransactionId {
        &self.declared.txn_id
    }
}

impl TransactionRetirement for Transaction<'_> {
    type RetireError = DispositionError;
}

impl<'t> Transaction<'t> {
    /// Declares a transaction with a default controller
    ///
    /// The user needs to supply a name for the underlying control link.
    pub async fn declare(
        controller: &'t Controller,
        global_id: impl Into<Option<TransactionId>>,
    ) -> Result<Transaction<'t>, ControllerSendError> {
        let mut inner = controller.inner.lock().await;
        let declared = declare_on_link(
            inner.as_mut().expect("borrowed controller"),
            global_id.into(),
        )
        .await?;
        Ok(Self {
            controller,
            declared,
            is_discharged: false,
            discharge_started: false,
        })
    }
}

impl TransactionPosting for Transaction<'_> {}

impl TransactionAcquisition for Transaction<'_> {}

impl TransactionExt for Transaction<'_> {}

tokio::task_local! {
    static PARTICIPATION: std::sync::Arc<std::sync::atomic::AtomicBool>;
}

/// Record the first native handoff of the scoped Post or retirement, including
/// a first fragment followed by cancellation before the last fragment.
pub async fn track_work<F: Future>(
    dispatched: std::sync::Arc<std::sync::atomic::AtomicBool>,
    work: F,
) -> F::Output {
    PARTICIPATION.scope(dispatched, work).await
}

pub(crate) fn work_dispatched() {
    let _ = PARTICIPATION.try_with(|flag| flag.store(true, std::sync::atomic::Ordering::Release));
}
