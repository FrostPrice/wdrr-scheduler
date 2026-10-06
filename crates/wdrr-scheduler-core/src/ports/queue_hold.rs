use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{ActorId, EffectiveUserId, ErrorCode, PartitionKey};

/// An operator command scoped to one user FIFO in one partition.
pub struct QueueHoldCommand {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueHoldOutcome {
    Changed,
    AlreadyInRequestedState,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueHoldError {
    Unavailable,
}

impl fmt::Display for QueueHoldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("queue hold unavailable")
    }
}

impl Error for QueueHoldError {}

pub type QueueHoldFuture<'a> =
    Pin<Box<dyn Future<Output = Result<QueueHoldOutcome, QueueHoldError>> + Send + 'a>>;

/// Sets a queue hold without changing its FIFO, pending quota, or active lease.
/// Repeating the requested state is idempotent and creates no new audit row.
pub trait QueueHoldRepository: Send + Sync {
    fn set_held<'a>(&'a self, command: &'a QueueHoldCommand, held: bool) -> QueueHoldFuture<'a>;
}
