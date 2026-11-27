use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{
    ActorId, CompletionEvent, DeliveryId, ErrorCode, JobId, OutboxLimits, TransitionVersion,
};

pub type CancellationEvent = CompletionEvent;

pub struct CancellationCommand {
    pub job_id: JobId,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancellationOutcome {
    Cancelled {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    AlreadyCancelled {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    /// A started lease retains its reservation until lease-safe recovery.
    Requested,
    AlreadyRequested,
    AlreadyTerminal,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancellationError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for CancellationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent cancellation state"),
            Self::Unavailable => f.write_str("cancellation unavailable"),
        }
    }
}

impl Error for CancellationError {}

pub type CancellationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<CancellationOutcome, CancellationError>> + Send + 'a>>;

/// Cancels an unleased or leased-but-unstarted job immediately. A started
/// lease receives a durable request for lease-safe recovery. The caller owns
/// the application event and audit identity.
pub trait CancellationRepository: Send + Sync {
    fn cancel<'a>(
        &'a self,
        command: &'a CancellationCommand,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> CancellationFuture<'a>;
}

/// Exact application-authorized identity for a current-job lifecycle command.
pub struct ScopedCancellationCommand {
    pub scope: crate::JobInspectionScope,
    pub actor: crate::ActorId,
    pub reason: crate::ErrorCode,
}

/// Same lifecycle rules as CancellationRepository, with all identity predicates
/// at discovery and under normal writer locks. Scope mismatch returns NotFound.
pub trait ScopedCancellationRepository: Send + Sync {
    fn cancel_scoped<'a>(
        &'a self,
        command: &'a ScopedCancellationCommand,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> CancellationFuture<'a>;
}
