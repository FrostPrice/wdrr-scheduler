use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{ActorId, EffectiveUserId, ErrorCode, PartitionKey, ReconciliationLimit};

/// An audited request to repair one stored FIFO head after exact verification.
pub struct HeadRepairCommand {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub limit: ReconciliationLimit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadRepairOutcome {
    Repaired {
        previous: u64,
        corrected: u64,
    },
    AlreadyCorrect,
    /// The active job count exceeds the caller's verification budget.
    Incomplete,
    /// A queue counter drift requires a separate, wider repair decision.
    CountMismatch {
        stored: u64,
        observed: u64,
    },
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadRepairError {
    InconsistentState,
    Unavailable,
}

impl fmt::Display for HeadRepairError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InconsistentState => f.write_str("scheduler head repair found invalid state"),
            Self::Unavailable => f.write_str("scheduler head repair unavailable"),
        }
    }
}
impl Error for HeadRepairError {}

pub type HeadRepairFuture<'a> =
    Pin<Box<dyn Future<Output = Result<HeadRepairOutcome, HeadRepairError>> + Send + 'a>>;

/// Repairs only a queue's head and WDRR credit, after a bounded exact count.
/// Authorization is supplied by the application before calling this port.
pub trait HeadRepairRepository: Send + Sync {
    fn repair_head<'a>(&'a self, command: &'a HeadRepairCommand) -> HeadRepairFuture<'a>;
}
