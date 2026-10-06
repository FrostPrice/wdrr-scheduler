use std::{error::Error, fmt, future::Future, num::NonZeroU16, pin::Pin, time::Duration};

use crate::{CompletionEvent, DeliveryId, JobId, OutboxLimits, RetryPolicy, TransitionVersion};

pub type InsufficientWindowEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedInsufficientWindowLease {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsufficientWindowRecoveryBatch {
    pub failed: Vec<FailedInsufficientWindowLease>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsufficientWindowRecoveryError {
    InvalidDelay,
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for InsufficientWindowRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Error for InsufficientWindowRecoveryError {}

pub type InsufficientWindowRecoveryFuture<'a> = Pin<
    Box<
        dyn Future<
                Output = Result<InsufficientWindowRecoveryBatch, InsufficientWindowRecoveryError>,
            > + Send
            + 'a,
    >,
>;

/// Fails expired started leases that have retry budget but cannot become
/// ready before their business deadline with the supplied positive delay.
pub trait InsufficientWindowRecoveryRepository: Send + Sync {
    fn fail_insufficient_window<'a>(
        &'a self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay: Duration,
        event: &'a InsufficientWindowEvent,
        outbox_limits: OutboxLimits,
    ) -> InsufficientWindowRecoveryFuture<'a>;
}
