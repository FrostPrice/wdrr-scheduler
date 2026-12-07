//! Non-authoritative read projections, repository composition and bounded codecs.
//!
//! Applications authorize the exact scope before reading projections. Values
//! never grant scheduling or execution authority. Explicit L1 storage and optional
//! Redis composition use bounded expiry and source fallback under decision 0104.
mod projection;
mod source;
pub use projection::{CandidateHint, CandidateHints, ProjectionKey, ProjectionValue};
pub use source::{ProjectionRepositories, ProjectionSource};

mod codec;
pub use codec::{CacheCodecError, CacheEntryLimit, ProjectionCodec, ProjectionIdentity};

mod settings;
pub use settings::{
    CacheSettingsError, MemoryCacheSettings, ProjectionBatchLimit, SystemMonotonicClock,
};
mod read;
pub use read::{
    CacheReadError, ProjectionOrigin, ProjectionRead, ProjectionRequest, RefreshFailure,
    RefreshReport,
};

mod memory;
pub use memory::MemoryProjectionCache;

#[cfg(feature = "redis")]
mod redis_store;
#[cfg(feature = "redis")]
pub use redis_store::{
    RedisCacheError, RedisCacheSettings, RedisProjectionEntry, RedisProjectionStore,
};

mod wake;
pub use wake::CachedPartitionWakeRepository;
