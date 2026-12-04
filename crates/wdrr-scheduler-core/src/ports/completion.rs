use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;

use crate::{DeliveryId, EventType, OutboxLimits, StartedAttempt, TransitionVersion};

/// Application-encoded event body for a durable terminal completion.
/// Keep the body free of secrets and validate it against `OutboxLimits`.
pub struct CompletionEvent {
    pub event_type: EventType,
    pub payload_version: NonZeroU16,
    pub body: Vec<u8>,
}

/// Event supplied when a started attempt succeeds.
pub type SuccessEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SuccessCompletionOutcome {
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
pub enum SuccessCompletionError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl Display for SuccessCompletionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent durable completion state"),
            Self::Unavailable => f.write_str("completion unavailable"),
        }
    }
}

impl Error for SuccessCompletionError {}

pub type SuccessCompletionFuture<'a> = Pin<
    Box<dyn Future<Output = Result<SuccessCompletionOutcome, SuccessCompletionError>> + Send + 'a>,
>;

/// Records a successful started attempt, releases its reservation, advances
/// the FIFO head, and writes the outbox event in one PostgreSQL transaction.
/// A confirmed success may win over a concurrent cancellation request; the
/// request remains in audit history.
///
/// Storage unavailability can leave the commit outcome uncertain. Repeating a
/// matching completion resolves an already-recorded success using its stored
/// delivery/version, without another terminal transition or handler call.
pub trait SuccessCompletionRepository: Send + Sync {
    fn complete_success<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a SuccessEvent,
        limits: OutboxLimits,
    ) -> SuccessCompletionFuture<'a>;
}
