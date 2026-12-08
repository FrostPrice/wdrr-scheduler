use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{CancellationEvent, DeliveryId, OutboxLimits, StartedAttempt, TransitionVersion};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartedCancellationOutcome {
    Cancelled {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    AlreadyCancelled {
        delivery_id: DeliveryId,
        transition_version: TransitionVersion,
    },
    NotRequested,
    NotStarted,
    StaleLease,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartedCancellationError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for StartedCancellationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Error for StartedCancellationError {}

pub type StartedCancellationFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<StartedCancellationOutcome, StartedCancellationError>>
            + Send
            + 'a,
    >,
>;

/// Acknowledges a requested cancellation after the current started worker
/// returns. The application event must describe any uncertain external result.
pub trait StartedCancellationRepository: Send + Sync {
    fn acknowledge<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a CancellationEvent,
        limits: OutboxLimits,
    ) -> StartedCancellationFuture<'a>;
}
