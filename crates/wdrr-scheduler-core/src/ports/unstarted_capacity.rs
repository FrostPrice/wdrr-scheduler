use crate::{ActorId, ErrorCode, InspectionFuture, PartitionKey};
use std::{error::Error, fmt, future::Future, num::NonZeroU32, pin::Pin};

/// The application authorizes the actor before changing a partition's cap.
pub struct UnstartedCapacityCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub max_unstarted: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnstartedCapacitySnapshot {
    pub max_unstarted: NonZeroU32,
    pub max_in_flight: NonZeroU32,
    pub unstarted: u32,
    pub in_flight: u32,
    pub version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnstartedCapacityOutcome {
    Changed(UnstartedCapacitySnapshot),
    AlreadyInRequestedState(UnstartedCapacitySnapshot),
    AboveProviderConcurrency { maximum: NonZeroU32 },
    BelowCurrentReservations { unstarted: u32 },
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnstartedCapacityError {
    InvalidLimit,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}
impl fmt::Display for UnstartedCapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimit => "unstarted capacity exceeds database limits",
            Self::VersionExhausted => "unstarted capacity version exhausted",
            Self::InconsistentState => "unstarted capacity state inconsistent",
            Self::Unavailable => "unstarted capacity unavailable",
        })
    }
}
impl Error for UnstartedCapacityError {}
pub type UnstartedCapacityFuture<'a> = Pin<
    Box<dyn Future<Output = Result<UnstartedCapacityOutcome, UnstartedCapacityError>> + Send + 'a>,
>;

/// Preserves existing leases. A decrease below current unstarted reservations
/// is refused; it may be retried after those handoffs start or release.
pub trait UnstartedCapacityRepository: Send + Sync {
    fn set_unstarted_capacity<'a>(
        &'a self,
        command: &'a UnstartedCapacityCommand,
    ) -> UnstartedCapacityFuture<'a>;
}

/// Read-only policy and reservation observations never authorize execution.
pub trait UnstartedCapacityInspectionRepository: Send + Sync {
    fn unstarted_capacity<'a>(
        &'a self,
        partition: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<UnstartedCapacitySnapshot>>;
}
