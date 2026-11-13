use crate::{ActorId, EffectiveUserId, ErrorCode, PartitionKey, Weight};
use std::{error::Error, fmt, future::Future, pin::Pin};

/// The application authorizes the actor before calling a policy control port.
pub struct PartitionPauseCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub paused: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionPauseOutcome {
    Changed,
    AlreadyInRequestedState,
    /// This command does not change a partition in draining mode.
    Draining,
    NotFound,
}

pub struct QueueWeightCommand {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub weight: Weight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueWeightOutcome {
    Changed { previous: Weight, current: Weight },
    AlreadyInRequestedState,
    ExceedsMaximum { maximum: Weight },
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyControlError {
    InconsistentState,
    Unavailable,
}
impl fmt::Display for PolicyControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InconsistentState => "policy control found inconsistent state",
            Self::Unavailable => "policy control unavailable",
        })
    }
}
impl Error for PolicyControlError {}
pub type PolicyControlFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, PolicyControlError>> + Send + 'a>>;

/// Changes active/paused mode without cancelling jobs or revoking existing leases.
/// Normal admission, claim, and attempt-start transactions recheck this mode.
/// Repeating the current state creates no audit row.
pub trait PartitionPauseRepository: Send + Sync {
    fn set_paused<'a>(
        &'a self,
        command: &'a PartitionPauseCommand,
    ) -> PolicyControlFuture<'a, PartitionPauseOutcome>;
}

/// Changes one queue's weight within the partition maximum. Existing deficit,
/// funded visit, FIFO, leases, and rate slots are retained; the new weight
/// determines the quantum at the next unfunded eligible visit.
pub trait QueueWeightRepository: Send + Sync {
    fn set_weight<'a>(
        &'a self,
        command: &'a QueueWeightCommand,
    ) -> PolicyControlFuture<'a, QueueWeightOutcome>;
}

/// Stop new admission while allowing accepted work to finish. The application
/// authorizes the actor before calling this port.
pub struct PartitionDrainCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub draining: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionDrainOutcome {
    Changed,
    AlreadyInRequestedState,
    /// Stopping drain cannot resume an explicitly paused partition.
    Paused,
    NotFound,
}

/// Draining preserves leases and allows normal claim/start for accepted jobs.
/// Entering drain can replace paused mode; stopping drain only resumes draining.
pub trait PartitionDrainRepository: Send + Sync {
    fn set_draining<'a>(
        &'a self,
        command: &'a PartitionDrainCommand,
    ) -> PolicyControlFuture<'a, PartitionDrainOutcome>;
}
