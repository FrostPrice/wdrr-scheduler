use std::{error::Error, fmt, future::Future, num::NonZeroU16, pin::Pin};

use crate::{CompletionEvent, DeliveryId, JobId, OutboxLimits, RetryPolicy, TransitionVersion};

/// Application-encoded event used for each exhausted lease in one batch.
pub type ExhaustedLeaseEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedExhaustedLease {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExhaustedLeaseRecoveryBatch {
    pub failed: Vec<FailedExhaustedLease>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExhaustedLeaseRecoveryError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for ExhaustedLeaseRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent exhausted lease state"),
            Self::Unavailable => f.write_str("exhausted lease recovery unavailable"),
        }
    }
}

impl Error for ExhaustedLeaseRecoveryError {}

pub type ExhaustedLeaseRecoveryFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<ExhaustedLeaseRecoveryBatch, ExhaustedLeaseRecoveryError>>
            + Send
            + 'a,
    >,
>;

/// Terminalizes up to `limit` expired started leases whose attempt count has
/// reached the supplied budget. Other leased terminal reasons use separate paths.
pub trait ExhaustedLeaseRecoveryRepository: Send + Sync {
    fn fail_exhausted<'a>(
        &'a self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        event: &'a ExhaustedLeaseEvent,
        outbox_limits: OutboxLimits,
    ) -> ExhaustedLeaseRecoveryFuture<'a>;
}
