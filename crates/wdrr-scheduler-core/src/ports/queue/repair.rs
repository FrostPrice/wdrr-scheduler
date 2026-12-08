use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{ActorId, EffectiveUserId, ErrorCode, PartitionKey, ReconciliationLimit};

/// Stored or verified state for one user FIFO.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRepairValues {
    pub pending: u64,
    pub head: Option<u64>,
}

/// An audited request to repair one FIFO head and pending count together.
pub struct QueueRepairCommand {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub limit: ReconciliationLimit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueRepairOutcome {
    Repaired {
        previous: QueueRepairValues,
        corrected: QueueRepairValues,
    },
    AlreadyCorrect,
    /// The active job count exceeds the caller's verification budget.
    Incomplete,
    /// The exact active count exceeds the current per-user quota.
    ExceedsLimits,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueRepairError {
    InconsistentState,
    Unavailable,
}

impl fmt::Display for QueueRepairError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InconsistentState => f.write_str("scheduler queue repair found invalid state"),
            Self::Unavailable => f.write_str("scheduler queue repair unavailable"),
        }
    }
}
impl Error for QueueRepairError {}

pub type QueueRepairFuture<'a> =
    Pin<Box<dyn Future<Output = Result<QueueRepairOutcome, QueueRepairError>> + Send + 'a>>;

/// Repairs a queue's head and pending count after a bounded exact recount.
/// Authorization is supplied by the application before calling this port.
pub trait QueueRepairRepository: Send + Sync {
    fn repair_queue<'a>(&'a self, command: &'a QueueRepairCommand) -> QueueRepairFuture<'a>;
}
