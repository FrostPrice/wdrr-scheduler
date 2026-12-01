use crate::{ActorId, ErrorCode, JobId, TransitionVersion};
use std::{error::Error, fmt, future::Future, pin::Pin, time::SystemTime};

/// The application authorizes this retry-delay override before invoking the port.
/// The observed lifecycle version identifies the retry cycle to change.
pub struct RetryWakeCommand {
    pub job_id: JobId,
    pub expected_transition_version: TransitionVersion,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryWakeOutcome {
    Woken {
        previous_ready_at: SystemTime,
        ready_at: SystemTime,
    },
    AlreadyReady {
        ready_at: SystemTime,
    },
    StaleVersion {
        current: u64,
    },
    NotRetryWait,
    NotQueueHead,
    CancellationRequested,
    BusinessDeadlineElapsed,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryWakeError {
    InconsistentState,
    Unavailable,
}
impl fmt::Display for RetryWakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InconsistentState => "retry wake found inconsistent state",
            Self::Unavailable => "retry wake unavailable",
        })
    }
}
impl Error for RetryWakeError {}
pub type RetryWakeFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RetryWakeOutcome, RetryWakeError>> + Send + 'a>>;

/// Makes one future, unleased retry head due without changing its retry cycle,
/// FIFO, credit, attempts, rates, or counters. Held/paused gates remain intact.
/// This never revives terminal work or authorizes provider execution.
pub trait RetryWakeRepository: Send + Sync {
    fn wake_retry<'a>(&'a self, command: &'a RetryWakeCommand) -> RetryWakeFuture<'a>;
}

/// Application-authorized wake constrained to the exact route identity.
/// Scope must be revalidated under the mutation's normal writer locks.
pub struct ScopedRetryWakeCommand {
    pub scope: crate::JobInspectionScope,
    pub expected_transition_version: TransitionVersion,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

/// Same readiness-only semantics as RetryWakeRepository, with authoritative
/// partition/user/job predicates before discovery and under writer locks.
/// Missing or mismatched identity returns NotFound without version disclosure.
pub trait ScopedRetryWakeRepository: Send + Sync {
    fn wake_scoped_retry<'a>(&'a self, command: &'a ScopedRetryWakeCommand) -> RetryWakeFuture<'a>;
}
