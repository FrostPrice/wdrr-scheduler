use std::{error::Error, fmt, future::Future, num::NonZeroU16, pin::Pin};

use crate::{CompletionEvent, DeliveryId, JobId, OutboxLimits, TransitionVersion};

/// Application-encoded event for a bounded leased-deadline expiry batch.
pub type LeasedExpiryEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiredLeasedJob {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedExpiryBatch {
    pub expired: Vec<ExpiredLeasedJob>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeasedExpiryError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for LeasedExpiryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent leased expiry state"),
            Self::Unavailable => f.write_str("leased expiry unavailable"),
        }
    }
}

impl Error for LeasedExpiryError {}

pub type LeasedExpiryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<LeasedExpiryBatch, LeasedExpiryError>> + Send + 'a>>;

/// Expires business-deadline jobs only after their worker lease has expired.
/// Cancellation requests use a separate terminal path.
pub trait LeasedExpiryRepository: Send + Sync {
    fn expire_due<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a LeasedExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> LeasedExpiryFuture<'a>;
}
