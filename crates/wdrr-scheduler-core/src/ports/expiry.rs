use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;

use crate::{CompletionEvent, DeliveryId, JobId, OutboxLimits, TransitionVersion};

/// Application-encoded event used for each expiry in one bounded batch.
/// The envelope supplies the individual job ID and transition version.
pub type ExpiryEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiredJob {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiryBatch {
    pub expired: Vec<ExpiredJob>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl Display for ExpiryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent durable expiry state"),
            Self::Unavailable => f.write_str("expiry unavailable"),
        }
    }
}

impl Error for ExpiryError {}

pub type ExpiryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ExpiryBatch, ExpiryError>> + Send + 'a>>;

/// Expires up to a bounded number of due, unleased jobs using database time.
/// Each terminal transition commits FIFO state, counters, audit, and outbox
/// together. A leased job is never inferred safe to expire through this port.
pub trait ExpiryRepository: Send + Sync {
    fn expire_due<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> ExpiryFuture<'a>;
}
