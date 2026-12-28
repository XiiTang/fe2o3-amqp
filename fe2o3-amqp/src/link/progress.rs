//! What one send learns before its settlement.
use std::{fmt, future::Future, sync::Arc};

use fe2o3_amqp_types::messaging::DeliveryState;

/// A fact about a send that has not settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendProgress<'a> {
    /// The link has no credit for the message, and the send begins to wait.
    /// The wake for a grant is registered before this report.
    CreditWait,
    /// That wait ended with credit, which another drain can still take. A
    /// message that then finds none waits again and reports again. A send that
    /// ends while it waits reports nothing here.
    CreditReady,
    /// The peer sent this state and left the delivery unsettled. A state that
    /// settles the delivery is its answer and is not reported here.
    Unsettled(&'a DeliveryState),
}

tokio::task_local! {
    static OBSERVER: SendObserver;
}

/// Follows the sends of one scoped operation.
///
/// It is captured before the message is registered as unsettled. It runs
/// outside the unsettled store's lock, on the sending task or the session
/// engine, and must not block or re-enter either.
#[derive(Clone)]
pub struct SendObserver(Arc<dyn Fn(SendProgress<'_>) + Send + Sync>);

impl fmt::Debug for SendObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendObserver")
    }
}

impl SendObserver {
    /// Builds an observer.
    pub fn new(observer: impl Fn(SendProgress<'_>) + Send + Sync + 'static) -> Self {
        Self(Arc::new(observer))
    }

    /// Polls `operation` with this observer installed.
    pub async fn scope<F: Future>(self, operation: F) -> F::Output {
        OBSERVER.scope(self, operation).await
    }

    pub(crate) fn current() -> Option<Self> {
        OBSERVER.try_with(Clone::clone).ok()
    }

    pub(crate) fn report(&self, progress: SendProgress<'_>) {
        (self.0)(progress)
    }
}
