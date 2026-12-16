use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;

use crate::{
    CoordinatorId, EffectiveUserId, ExecutionTiming, HandoffLimits, JobId, PartitionKey,
    SchedulerFence,
};

/// A provisional FIFO head found by a fenced ring visit. It is neither a job
/// lease nor authorization to start an external attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedHead {
    pub effective_user: EffectiveUserId,
    pub job_id: JobId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingPreparationOutcome {
    Candidate(PreparedHead),
    /// The budget ended or a lap had no eligible heads; continue promptly from durable state.
    Continue,
    /// No unheld, nonempty queue currently appears in the active ring.
    NoActiveQueue,
    /// The partition is absent, locked by another transaction, or not active.
    PartitionUnavailable,
    /// Owner, fence, or lease expiry no longer authorizes ring preparation.
    StaleCoordinator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingPreparationError {
    InvalidLimits,
    InconsistentState,
    Unavailable,
}

impl Display for RingPreparationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => f.write_str("invalid claim timing limits"),
            Self::InconsistentState => f.write_str("inconsistent durable ring state"),
            Self::Unavailable => f.write_str("ring preparation unavailable"),
        }
    }
}

impl Error for RingPreparationError {}

pub type RingPreparationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RingPreparationOutcome, RingPreparationError>> + Send + 'a>>;

/// Visits at most `budget` active ring positions under the current coordinator
/// fence. Use the same timing and handoff limits as the subsequent claim.
/// Block heads that cannot fit the entire claim window before funding.
/// Commits cursor, turn, and WDRR visit credit together. A candidate
/// must be revalidated by a later claim transaction before any lease exists.
pub trait RingPreparationRepository: Send + Sync {
    fn prepare<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        budget: NonZeroU16,
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> RingPreparationFuture<'a>;
}
