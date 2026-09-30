use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;

use crate::{CompletionEvent, DeliveryId, OutboxLimits, StartedAttempt, TransitionVersion};

/// Application-encoded terminal failure event. Its body is opaque to the scheduler.
pub type FailureEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureCompletionOutcome {
    Completed {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    AlreadyCompleted {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    StaleLease,
    NotStarted,
    CancellationRequested,
    BusinessDeadlineElapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureCompletionError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl Display for FailureCompletionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent durable completion state"),
            Self::Unavailable => f.write_str("completion unavailable"),
        }
    }
}

impl Error for FailureCompletionError {}

pub type FailureCompletionFuture<'a> = Pin<
    Box<dyn Future<Output = Result<FailureCompletionOutcome, FailureCompletionError>> + Send + 'a>,
>;

/// Records a terminal failure only for the current started lease.
pub trait FailureCompletionRepository: Send + Sync {
    fn complete_failure<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a FailureEvent,
        limits: OutboxLimits,
    ) -> FailureCompletionFuture<'a>;
}
