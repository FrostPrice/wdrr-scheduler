use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;

use crate::{
    ClaimedJob, CoordinatorId, ExecutionTiming, HandoffLimits, LeaseToken, PartitionKey,
    PreparedHead, SchedulerFence, WorkerId,
};

/// A claim consumes a prepared FIFO head only after revalidating it under
/// PostgreSQL locks. A claim is not permission to call the external provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    Claimed(Box<ClaimedJob>),
    StaleCandidate,
    StaleCoordinator,
    CapacityUnavailable,
    /// Provider slot is closed for the entire partition.
    RateUnavailable,
    /// The selected user lost its rate slot. Its visit ended without a debit.
    UserRateUnavailable,
    PartitionUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimError {
    InvalidLimits,
    DuplicateLeaseToken,
    InconsistentState,
    Unavailable,
}

impl Display for ClaimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => {
                f.write_str("claim limits are invalid or exceed database bounds")
            }
            Self::DuplicateLeaseToken => f.write_str("lease token is already in use"),
            Self::InconsistentState => f.write_str("inconsistent durable claim state"),
            Self::Unavailable => f.write_str("claim unavailable"),
        }
    }
}

impl Error for ClaimError {}

pub type ClaimFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ClaimOutcome, ClaimError>> + Send + 'a>>;

/// Atomically debits WDRR credit and reserves an unstarted worker handoff.
/// The caller must provide a fresh, globally unique token and a ready worker.
/// The unstarted ceiling is the smaller of the caller cap and durable policy.
pub trait ClaimRepository: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn claim<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        candidate: &'a PreparedHead,
        worker: &'a WorkerId,
        lease_token: &'a LeaseToken,
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> ClaimFuture<'a>;
}
