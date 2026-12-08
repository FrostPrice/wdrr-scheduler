use std::{error::Error, fmt, future::Future, num::NonZeroU16, pin::Pin, time::Duration};

use crate::{JobId, RetryPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedLeaseRecoveryBatch {
    pub retried: Vec<JobId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartedLeaseRecoveryError {
    InvalidDelay,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for StartedLeaseRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Error for StartedLeaseRecoveryError {}

pub type StartedLeaseRecoveryFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<StartedLeaseRecoveryBatch, StartedLeaseRecoveryError>>
            + Send
            + 'a,
    >,
>;

/// Recovers expired started leases that still have retry budget and time.
/// The caller supplies a positive delay; terminal cases are handled separately.
pub trait StartedLeaseRecoveryRepository: Send + Sync {
    fn recover_expired(
        &self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay: Duration,
    ) -> StartedLeaseRecoveryFuture<'_>;
}
