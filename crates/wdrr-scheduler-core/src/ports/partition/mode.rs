use crate::{ActorId, ErrorCode, PartitionKey, PolicyControlFuture};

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

/// Changes active/paused mode without cancelling jobs or revoking existing leases.
/// Normal admission, claim, and attempt-start transactions recheck this mode.
/// Repeating the current state creates no audit row.
pub trait PartitionPauseRepository: Send + Sync {
    fn set_paused<'a>(
        &'a self,
        command: &'a PartitionPauseCommand,
    ) -> PolicyControlFuture<'a, PartitionPauseOutcome>;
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
