use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use crate::{CoordinatorId, PartitionKey, SchedulerFence};

/// A committed partition lease. Claim transactions must still check the owner,
/// fence, and expiry under the partition lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoordinatorLease {
    pub fence: SchedulerFence,
    pub expires_at: SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorError {
    InvalidDuration,
    FenceExhausted,
    Unavailable,
}

impl Display for CoordinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDuration => f.write_str("invalid coordinator lease duration"),
            Self::FenceExhausted => f.write_str("coordinator fence exhausted"),
            Self::Unavailable => f.write_str("coordinator repository unavailable"),
        }
    }
}

impl Error for CoordinatorError {}

pub type CoordinatorFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<CoordinatorLease>, CoordinatorError>> + Send + 'a>>;

/// Acquires or renews the durable partition coordinator lease.
///
/// `None` means the partition is absent or another owner still has a live
/// lease. Reacquisition after expiry starts a new fence generation, including
/// when the same owner ID is reused. A failed renewal cannot extend a lease.
pub trait CoordinatorRepository: Send + Sync {
    fn acquire<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        duration: Duration,
    ) -> CoordinatorFuture<'a>;

    fn renew<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        duration: Duration,
    ) -> CoordinatorFuture<'a>;
}
