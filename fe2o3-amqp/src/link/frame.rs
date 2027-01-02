use fe2o3_amqp_types::performatives::{Attach, Detach, Disposition, Transfer};

use crate::{
    endpoint::{AttachmentId, InputHandle, LinkFlow},
    Payload,
};

#[cfg(feature = "transaction")]
use fe2o3_amqp_types::transaction::TransactionId;

pub(crate) type LinkIncomingItem = LinkFrame;

/// Link frames.
///
/// This is a subset of the AMPQ frames. A transfer, flow or detach names the
/// attachment it was made for: one a link sends goes out only while that
/// attachment still holds its output handle (`Session::is_current_output_attachment`),
/// and one the session relays to a link carries the relay's.
// #[derive(Debug)]
pub(crate) enum LinkFrame {
    TransferLimitExceeded {
        first: bool,
        more: bool,
        _window_slot: Option<crate::session::receive_window::Slot>,
    },
    Attach(Attach),
    Flow(LinkFlow, AttachmentId),
    Transfer {
        input_handle: InputHandle,
        attachment: AttachmentId,
        performative: Transfer,
        payload: Payload,
        window_slot: Option<crate::session::receive_window::Slot>,
        /// Incoming only: the link credit a new delivery's first transfer spent.
        credit: Option<super::credit::CreditTicket>,
        queue_slot: Option<crate::session::transfer_queue::TransferSlots>,
    },
    Disposition(Disposition, AttachmentId),
    Detach(Detach, AttachmentId),
    /// Incoming to a receiver only: the peer finished a requested drain.
    Drained(super::state::DrainReport),

    #[cfg(feature = "transaction")]
    /// Indicating to the receiver that Txn controller side is requesting for
    /// a transactional acquisition
    Acquisition(TransactionId),
}

pub(crate) fn clear_continuation_fields(transfer: &mut Transfer) {
    transfer.delivery_id = None;
    transfer.delivery_tag = None;
    transfer.message_format = None;
    transfer.settled = None;
    transfer.rcv_settle_mode = None;
}

impl std::fmt::Debug for LinkFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TransferLimitExceeded { .. } => f.write_str("TransferLimitExceeded"),
            Self::Attach(arg0) => f.debug_tuple("Attach").field(arg0).finish(),
            Self::Flow(arg0, arg1) => f.debug_tuple("Flow").field(arg0).field(arg1).finish(),
            Self::Transfer {
                input_handle,
                attachment,
                performative,
                payload,
                ..
            } => f
                .debug_struct("Transfer")
                .field("input_handle", input_handle)
                .field("attachment", attachment)
                .field("performative", performative)
                .field("payload.len", &payload.len())
                .finish(),
            Self::Disposition(arg0, arg1) => f
                .debug_tuple("Disposition")
                .field(arg0)
                .field(arg1)
                .finish(),
            Self::Detach(arg0, arg1) => f.debug_tuple("Detach").field(arg0).field(arg1).finish(),
            Self::Drained(_) => f.write_str("Drained"),
            #[cfg(feature = "transaction")]
            Self::Acquisition(arg0) => f.debug_tuple("Acquisition").field(arg0).finish(),
        }
    }
}
