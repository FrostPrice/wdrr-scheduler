use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;

use crate::JobId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredHandoff {
    pub job_id: JobId,
    pub truncated_credit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffRecoveryBatch {
    pub recovered: Vec<RecoveredHandoff>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffRecoveryError {
    InconsistentState,
    Unavailable,
}

impl Display for HandoffRecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InconsistentState => f.write_str("inconsistent durable handoff state"),
            Self::Unavailable => f.write_str("handoff recovery unavailable"),
        }
    }
}

impl Error for HandoffRecoveryError {}

pub type HandoffRecoveryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<HandoffRecoveryBatch, HandoffRecoveryError>> + Send + 'a>>;

/// Scans at most `limit` expired unstarted leases and releases each under its
/// current database fence. Safe to run concurrently from multiple replicas.
pub trait HandoffRecoveryRepository: Send + Sync {
    fn recover_expired(&self, limit: NonZeroU16) -> HandoffRecoveryFuture<'_>;
}
