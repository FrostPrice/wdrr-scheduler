use std::{
    error::Error,
    fmt,
    num::NonZeroU32,
    time::{Duration, Instant},
};
use wdrr_scheduler_core::MonotonicClock;

/// Standard instance-local origin; no application wall-clock scheduling input.
pub struct SystemMonotonicClock {
    origin: Instant,
}
impl SystemMonotonicClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}
impl Default for SystemMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}
impl MonotonicClock for SystemMonotonicClock {
    fn elapsed(&self) -> Duration {
        self.origin.elapsed()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheSettingsError {
    InvalidCapacity,
    InvalidTtl,
    InvalidTimeout,
    InvalidBatchLimit,
    MemoryBudgetOverflow,
}
impl fmt::Display for CacheSettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidCapacity => "invalid memory cache capacity",
            Self::InvalidTtl => "invalid memory cache TTL",
            Self::InvalidTimeout => "invalid projection source timeout",
            Self::InvalidBatchLimit => "invalid projection refresh batch limit",
            Self::MemoryBudgetOverflow => "memory cache byte budget exceeds platform bounds",
        })
    }
}
impl Error for CacheSettingsError {}
/// Explicit resource/timing choices. TTL is residency, not current-state proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryCacheSettings {
    capacity: NonZeroU32,
    ttl: Duration,
    source_timeout: Duration,
}
impl MemoryCacheSettings {
    pub fn new(
        capacity: u32,
        ttl: Duration,
        source_timeout: Duration,
    ) -> Result<Self, CacheSettingsError> {
        let capacity = NonZeroU32::new(capacity).ok_or(CacheSettingsError::InvalidCapacity)?;
        if ttl.is_zero() || Instant::now().checked_add(ttl).is_none() {
            return Err(CacheSettingsError::InvalidTtl);
        }
        if source_timeout.is_zero() || Instant::now().checked_add(source_timeout).is_none() {
            return Err(CacheSettingsError::InvalidTimeout);
        }
        Ok(Self {
            capacity,
            ttl,
            source_timeout,
        })
    }
    pub fn capacity(self) -> u32 {
        self.capacity.get()
    }
    pub fn ttl(self) -> Duration {
        self.ttl
    }
    pub fn source_timeout(self) -> Duration {
        self.source_timeout
    }
}
/// Bound on attempted exact-key refreshes, including the failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectionBatchLimit(u16);
impl ProjectionBatchLimit {
    pub const MAX: u16 = 1000;
    pub fn new(limit: u16) -> Result<Self, CacheSettingsError> {
        if limit == 0 || limit > Self::MAX {
            Err(CacheSettingsError::InvalidBatchLimit)
        } else {
            Ok(Self(limit))
        }
    }
    pub fn get(self) -> u16 {
        self.0
    }
}
