use std::{error::Error, fmt, future::Future, pin::Pin, time::SystemTime};

use crate::{
    ActorId, ApplicationReferenceId, CompletionEvent, DeliveryId, ErrorCode, JobId, OutboxLimits,
    TransitionVersion,
};

pub struct QuarantineCommand {
    pub job_id: JobId,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

pub type QuarantineEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuarantineOutcome {
    Sidelined {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    AlreadySidelined {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    Leased,
    AlreadyTerminal,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseOutcome {
    Released,
    AlreadyReleased,
    NotSidelined,
    Expired,
    CapacityExceeded,
    PolicyRejected,
    ConflictingJobId,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineError {
    BodyTooLarge,
    VersionExhausted,
    SequenceExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for QuarantineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "quarantine error: {self:?}")
    }
}
impl Error for QuarantineError {}

pub type QuarantineFuture<'a> =
    Pin<Box<dyn Future<Output = Result<QuarantineOutcome, QuarantineError>> + Send + 'a>>;
pub type ReleaseFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ReleaseOutcome, QuarantineError>> + Send + 'a>>;

/// Sidelines unleased work, then admits one linked successor at the current FIFO tail.
/// The caller supplies authorization, audit identity, and the quarantine event.
pub trait QuarantineRepository: Send + Sync {
    fn quarantine<'a>(
        &'a self,
        command: &'a QuarantineCommand,
        event: &'a QuarantineEvent,
        limits: OutboxLimits,
    ) -> QuarantineFuture<'a>;
    fn release<'a>(
        &'a self,
        command: &'a QuarantineCommand,
        successor_id: &'a JobId,
        application_reference: &'a ApplicationReferenceId,
        expires_at: SystemTime,
    ) -> ReleaseFuture<'a>;
}
