use std::{error::Error, fmt, future::Future, num::NonZeroU16, pin::Pin};

use crate::{CancellationEvent, DeliveryId, JobId, OutboxLimits, TransitionVersion};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelledLeasedJob {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedCancellationBatch {
    pub cancelled: Vec<CancelledLeasedJob>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeasedCancellationError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for LeasedCancellationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent leased cancellation state"),
            Self::Unavailable => f.write_str("leased cancellation recovery unavailable"),
        }
    }
}

impl Error for LeasedCancellationError {}

pub type LeasedCancellationFuture<'a> = Pin<
    Box<dyn Future<Output = Result<LeasedCancellationBatch, LeasedCancellationError>> + Send + 'a>,
>;

/// Terminalizes requested leased cancellations after the worker lease ends.
/// Active leases keep their reservations and remain fenced to their worker.
pub trait LeasedCancellationRecoveryRepository: Send + Sync {
    fn recover_requested<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> LeasedCancellationFuture<'a>;
}
