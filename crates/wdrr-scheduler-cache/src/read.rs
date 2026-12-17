use crate::{ProjectionKey, ProjectionValue};
use std::{error::Error, fmt, future::poll_fn, pin::pin, task::Poll, time::Duration};
use wdrr_scheduler_core::InspectionError;

/// Keep the entire operation inside its cooperative timeout. When a late
/// poll finds both futures ready, Tokio would otherwise prefer the operation.
pub(crate) async fn timeout<T>(
    budget: Duration,
    operation: impl Future<Output = T>,
) -> Result<T, ()> {
    let start = tokio::time::Instant::now();
    let mut timed = pin!(tokio::time::timeout(budget, operation));
    poll_fn(|cx| {
        if start.elapsed() >= budget {
            return Poll::Ready(Err(()));
        }
        timed.as_mut().poll(cx).map_err(|_| ())
    })
    .await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionOrigin {
    Source,
    Memory,
    Redis,
}
/// Observed data and explicit provenance; never authority to execute work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionRead {
    pub value: Option<ProjectionValue>,
    pub origin: ProjectionOrigin,
    /// Remaining cache residency. None for a direct configured-source result.
    pub remaining_ttl: Option<Duration>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheReadError {
    InvalidVersionFloor,
    Source(InspectionError),
    SourceTimeout,
    SourceVersionTooOld,
    BatchLimitExceeded,
}
impl fmt::Display for CacheReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidVersionFloor => "invalid projection policy version floor",
            Self::Source(_) => "projection source read failed",
            Self::SourceTimeout => "projection source read timed out",
            Self::SourceVersionTooOld => {
                "projection source does not satisfy the policy version floor"
            }
            Self::BatchLimitExceeded => "projection refresh exceeds its batch limit",
        })
    }
}
impl Error for CacheReadError {}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionRequest {
    key: ProjectionKey,
    minimum_version: Option<u64>,
}
impl ProjectionRequest {
    pub fn new(key: ProjectionKey) -> Self {
        Self {
            key,
            minimum_version: None,
        }
    }
    pub fn with_minimum_version(
        key: ProjectionKey,
        minimum_version: u64,
    ) -> Result<Self, CacheReadError> {
        if minimum_version == 0
            || minimum_version > i64::MAX as u64
            || !matches!(
                key,
                ProjectionKey::ProviderRate(_)
                    | ProjectionKey::UserRate(_)
                    | ProjectionKey::ProviderConcurrency(_)
                    | ProjectionKey::UnstartedCapacity(_)
            )
        {
            return Err(CacheReadError::InvalidVersionFloor);
        }
        Ok(Self {
            key,
            minimum_version: Some(minimum_version),
        })
    }
    pub fn key(&self) -> &ProjectionKey {
        &self.key
    }
    pub fn minimum_version(&self) -> Option<u64> {
        self.minimum_version
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RefreshReport {
    pub attempted: u16,
    pub stored: u16,
    pub uncached: u16,
    pub missing: u16,
}
/// Earlier cache-only refreshes remain retained. Attempted includes the failed key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshFailure {
    pub report: RefreshReport,
    pub error: CacheReadError,
}
impl fmt::Display for RefreshFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "projection refresh stopped: {}", self.error)
    }
}
impl Error for RefreshFailure {}
