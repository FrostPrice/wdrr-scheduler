use crate::{
    CacheReadError, CacheSettingsError, MemoryCacheSettings, ProjectionBatchLimit, ProjectionCodec,
    ProjectionIdentity, ProjectionOrigin, ProjectionRead, ProjectionRequest, ProjectionSource,
    ProjectionValue, RefreshFailure, RefreshReport,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use wdrr_scheduler_core::MonotonicClock;

struct Entry {
    bytes: Arc<[u8]>,
    expires: Duration,
    #[cfg(feature = "redis")]
    redis_deadline: Option<Instant>,
    recency: u64,
}
impl Entry {
    fn remaining(&self, now: Duration) -> Duration {
        let local = self.expires.saturating_sub(now);
        #[cfg(feature = "redis")]
        if let Some(deadline) = self.redis_deadline {
            return local.min(deadline.saturating_duration_since(Instant::now()));
        }
        local
    }
}
#[derive(Default)]
struct State {
    entries: BTreeMap<ProjectionIdentity, Entry>,
    // One position per entry in each index, even after repeated hits.
    lru: BTreeMap<u64, ProjectionIdentity>,
    expiry: BTreeSet<(Duration, u64)>,
    // A coarse local clock can stay unchanged past Redis expiry. Keep
    // Redis deadlines independently indexed for eviction and resident counts.
    #[cfg(feature = "redis")]
    redis_expiry: BTreeSet<(Instant, u64)>,
    sequence: u64,
    last: Option<Duration>,
    generation: u64,
    disabled: bool,
}
impl State {
    fn invalidate(&mut self) {
        self.entries.clear();
        self.lru.clear();
        self.expiry.clear();
        #[cfg(feature = "redis")]
        self.redis_expiry.clear();
        self.sequence = 0;
        match self.generation.checked_add(1) {
            Some(next) => self.generation = next,
            None => self.disabled = true,
        }
    }
    fn observe(&mut self, now: Duration) {
        if self.last.is_some_and(|last| now < last) {
            self.invalidate();
        }
        self.last = Some(now);
    }
    fn remove(&mut self, id: &ProjectionIdentity) {
        if let Some(entry) = self.entries.get(id) {
            self.evict(entry.recency);
        }
    }
    fn expired(&self, now: Duration) -> Option<u64> {
        #[cfg(feature = "redis")]
        if let Some(&(deadline, recency)) = self.redis_expiry.first()
            && deadline <= Instant::now()
        {
            return Some(recency);
        }
        let &(expires, recency) = self.expiry.first()?;
        (expires <= now).then_some(recency)
    }
    fn evict(&mut self, recency: u64) {
        let id = self.lru.remove(&recency).expect("indexed resident");
        let entry = self.entries.remove(&id).expect("indexed resident");
        self.expiry.remove(&(entry.expires, recency));
        #[cfg(feature = "redis")]
        if let Some(deadline) = entry.redis_deadline {
            self.redis_expiry.remove(&(deadline, recency));
        }
    }
    fn next_recency(&mut self) -> u64 {
        if self.sequence == u64::MAX {
            self.invalidate();
        }
        self.sequence += 1;
        self.sequence
    }
    fn touch(&mut self, id: &ProjectionIdentity) {
        let recency = self.next_recency();
        if let Some(entry) = self.entries.get_mut(id) {
            let old = std::mem::replace(&mut entry.recency, recency);
            let key = self.lru.remove(&old).expect("indexed resident");
            self.lru.insert(recency, key);
            self.expiry.remove(&(entry.expires, old));
            self.expiry.insert((entry.expires, recency));
            #[cfg(feature = "redis")]
            if let Some(deadline) = entry.redis_deadline {
                self.redis_expiry.remove(&(deadline, old));
                self.redis_expiry.insert((deadline, recency));
            }
        }
    }
}
#[derive(Clone, Copy)]
struct Ticket {
    generation: u64,
    started: Duration,
}

/// Bounded advisory L1 over an explicit inspection source.
///
/// Requires a Tokio timer context. No cache retry/rebuild loops are started. Cache I/O
/// never authorizes execution; callers must retain normal database validation.
/// TTL bounds residency after insertion, not source freshness or replication lag.
/// Concurrent source publications are not ordered by policy version.
pub struct MemoryProjectionCache {
    source: Arc<dyn ProjectionSource>,
    clock: Arc<dyn MonotonicClock>,
    codec: ProjectionCodec,
    settings: MemoryCacheSettings,
    state: Mutex<State>,
    #[cfg(feature = "redis")]
    redis: Option<Arc<crate::RedisProjectionStore>>,
}
impl MemoryProjectionCache {
    pub fn new(
        source: Arc<dyn ProjectionSource>,
        clock: Arc<dyn MonotonicClock>,
        codec: ProjectionCodec,
        settings: MemoryCacheSettings,
    ) -> Result<Self, CacheSettingsError> {
        usize::try_from(settings.capacity())
            .ok()
            .and_then(|capacity| capacity.checked_mul(codec.entry_limit().get()))
            .ok_or(CacheSettingsError::MemoryBudgetOverflow)?;
        Ok(Self {
            source,
            clock,
            codec,
            settings,
            state: Mutex::new(State::default()),
            #[cfg(feature = "redis")]
            redis: None,
        })
    }
    /// Explicitly enable L2. Legacy construction remains L1/source only.
    ///
    /// ```
    /// use std::{sync::Arc, time::Duration};
    /// use wdrr_scheduler_cache::*;
    /// # fn compose(source: Arc<dyn ProjectionSource>, client: redis::Client)
    /// # -> Result<MemoryProjectionCache, Box<dyn std::error::Error>> {
    /// let store = Arc::new(RedisProjectionStore::new(client,
    ///     RedisCacheSettings::new(Duration::from_secs(2),
    ///         Duration::from_millis(100), Duration::from_millis(100))?));
    /// let cache = MemoryProjectionCache::new(source,
    ///     Arc::new(SystemMonotonicClock::new()),
    ///     ProjectionCodec::new("deployment", CacheEntryLimit::new(4096)?)?,
    ///     MemoryCacheSettings::new(32, Duration::from_secs(1), Duration::from_secs(1))?,
    /// )?.with_redis_store(store);
    /// # Ok(cache)
    /// # }
    /// ```
    #[cfg(feature = "redis")]
    pub fn with_redis_store(mut self, store: Arc<crate::RedisProjectionStore>) -> Self {
        self.redis = Some(store);
        self
    }
    fn lock(&self) -> MutexGuard<'_, State> {
        match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                state.invalidate();
                self.state.clear_poison();
                state
            }
        }
    }
    fn ticket(&self) -> Ticket {
        let mut state = self.lock();
        let now = self.clock.elapsed();
        state.observe(now);
        Ticket {
            generation: state.generation,
            started: now,
        }
    }
    fn meets_floor(request: &ProjectionRequest, value: &ProjectionValue) -> bool {
        request
            .minimum_version()
            .is_none_or(|floor| value.policy_version().is_some_and(|v| v >= floor))
    }
    fn lookup(
        &self,
        request: &ProjectionRequest,
        id: &ProjectionIdentity,
    ) -> Option<ProjectionRead> {
        let mut state = self.lock();
        let now = self.clock.elapsed();
        state.observe(now);
        if state.disabled {
            return None;
        }
        let entry = state.entries.get(id)?;
        if entry.remaining(now).is_zero() {
            state.remove(id);
            return None;
        }
        // Decode outside the mutex. A concurrent refresh, clear or eviction
        // must not let this read promote or remove a replacement entry.
        let bytes = Arc::clone(&entry.bytes);
        drop(state);
        let value = self.codec.decode(request.key(), &bytes).ok();
        let mut state = self.lock();
        let now = self.clock.elapsed();
        state.observe(now);
        let entry = state.entries.get(id)?;
        if !Arc::ptr_eq(&bytes, &entry.bytes) {
            return None;
        }
        let Some(value) = value.filter(|v| Self::meets_floor(request, v)) else {
            state.remove(id);
            return None;
        };
        let remaining = entry.remaining(now);
        if remaining.is_zero() {
            state.remove(id);
            return None;
        }
        state.touch(id);
        Some(ProjectionRead {
            value: Some(value),
            origin: ProjectionOrigin::Memory,
            remaining_ttl: Some(remaining),
        })
    }
    fn publish(
        &self,
        request: &ProjectionRequest,
        id: ProjectionIdentity,
        value: &ProjectionValue,
        ticket: Ticket,
    ) -> bool {
        let Ok(bytes) = self.codec.encode(request.key(), value) else {
            return false;
        };
        self.insert(id, bytes, ticket, None)
    }
    fn insert(
        &self,
        id: ProjectionIdentity,
        bytes: Vec<u8>,
        ticket: Ticket,
        deadline: Option<Instant>,
    ) -> bool {
        let bytes = Arc::from(bytes);
        let mut state = self.lock();
        let now = self.clock.elapsed();
        state.observe(now);
        if state.disabled || state.generation != ticket.generation || now < ticket.started {
            return false;
        }
        // A promoted entry must respect both TTLs even if the injected
        // clock has coarser resolution than either lifetime.
        let ttl = self.settings.ttl();
        let deadline = deadline.map(|remote| {
            Instant::now()
                .checked_add(ttl)
                .map_or(remote, |local| local.min(remote))
        });
        let ttl = deadline.map_or(ttl, |end| end.saturating_duration_since(Instant::now()));
        if ttl.is_zero() {
            return false;
        }
        let Some(expires) = now.checked_add(ttl) else {
            return false;
        };
        state.remove(&id);
        // Prefer expired entries even when they were recently accessed. One
        // eviction suffices, regardless of how many expired at the same time.
        if state.entries.len() >= self.settings.capacity() as usize {
            let victim = state
                .expired(now)
                .unwrap_or_else(|| *state.lru.first_key_value().expect("positive capacity").0);
            state.evict(victim);
        }
        let recency = state.next_recency();
        state.expiry.insert((expires, recency));
        #[cfg(feature = "redis")]
        if let Some(deadline) = deadline {
            state.redis_expiry.insert((deadline, recency));
        }
        state.lru.insert(recency, id.clone());
        state.entries.insert(
            id,
            Entry {
                bytes,
                expires,
                #[cfg(feature = "redis")]
                redis_deadline: deadline,
                recency,
            },
        );
        true
    }
    async fn fetch(
        &self,
        request: &ProjectionRequest,
    ) -> Result<(ProjectionRead, bool), CacheReadError> {
        let ticket = self.ticket();
        let value = crate::read::timeout(
            self.settings.source_timeout(),
            self.source.load(request.key()),
        )
        .await
        .map_err(|_| CacheReadError::SourceTimeout)?
        .map_err(CacheReadError::Source)?;
        let id = self
            .codec
            .identity(request.key())
            .expect("validated codec namespace");
        let stored = if let Some(value) = &value {
            value
                .validate_for(request.key())
                .map_err(CacheReadError::Source)?;
            if !Self::meets_floor(request, value) {
                return Err(CacheReadError::SourceVersionTooOld);
            }
            let memory = self.publish(request, id.clone(), value, ticket);
            #[cfg(feature = "redis")]
            let memory = if let Some(store) = &self.redis {
                if let Ok(bytes) = self.codec.encode(request.key(), value) {
                    store
                        .write(&id, &bytes, self.codec.entry_limit())
                        .await
                        .is_ok()
                        || memory
                } else {
                    memory
                }
            } else {
                memory
            };
            memory
        } else {
            // No negative cache. Only invalidate this exact observation, even if
            // another source request filled it while this request was in flight.
            self.lock().remove(&id);
            #[cfg(feature = "redis")]
            if let Some(store) = &self.redis {
                let _ = store.remove(&id).await;
            }
            false
        };
        Ok((
            ProjectionRead {
                value,
                origin: ProjectionOrigin::Source,
                remaining_ttl: None,
            },
            stored,
        ))
    }
    /// Read with explicit provenance and optional caller-known policy version.
    ///
    /// ```
    /// use std::{sync::Arc, time::Duration};
    /// use wdrr_scheduler_cache::*;
    /// # async fn example(source: Arc<dyn ProjectionSource>, request: ProjectionRequest)
    /// # -> Result<(), Box<dyn std::error::Error>> {
    /// let cache = MemoryProjectionCache::new(
    ///     source, Arc::new(SystemMonotonicClock::new()),
    ///     ProjectionCodec::new("deployment", CacheEntryLimit::new(4096)?)?,
    ///     MemoryCacheSettings::new(32, Duration::from_secs(2), Duration::from_secs(1))?,
    /// )?;
    /// let observation = cache.read(&request).await?;
    /// match observation.origin {
    ///     ProjectionOrigin::Source => assert!(observation.remaining_ttl.is_none()),
    ///     ProjectionOrigin::Memory | ProjectionOrigin::Redis => {
    ///         assert!(observation.remaining_ttl.is_some());
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read(
        &self,
        request: &ProjectionRequest,
    ) -> Result<ProjectionRead, CacheReadError> {
        let id = self
            .codec
            .identity(request.key())
            .expect("validated codec namespace");
        if let Some(hit) = self.lookup(request, &id) {
            return Ok(hit);
        }
        #[cfg(feature = "redis")]
        if let Some(hit) = self.read_redis(request, &id).await {
            return Ok(hit);
        }
        self.fetch(request).await.map(|(read, _)| read)
    }
    #[cfg(feature = "redis")]
    async fn read_redis(
        &self,
        request: &ProjectionRequest,
        id: &ProjectionIdentity,
    ) -> Option<ProjectionRead> {
        let store = self.redis.as_ref()?;
        let ticket = self.ticket();
        let (bytes, deadline) = store
            .read_with_deadline(id, self.codec.entry_limit())
            .await
            .ok()??;
        let value = self.codec.decode(request.key(), &bytes).ok()?;
        if !Self::meets_floor(request, &value) {
            return None;
        }
        self.insert(id.clone(), bytes, ticket, Some(deadline));
        let remaining_ttl = deadline.saturating_duration_since(Instant::now());
        if remaining_ttl.is_zero() {
            return None;
        }
        Some(ProjectionRead {
            value: Some(value),
            origin: ProjectionOrigin::Redis,
            remaining_ttl: Some(remaining_ttl),
        })
    }
    /// Sequential exact-key source reads. Earlier cache writes survive a later
    /// source error. Stored means at least one cache layer accepted the value.
    /// Oversized projections succeed but are counted as uncached.
    pub async fn refresh(
        &self,
        requests: &[ProjectionRequest],
        limit: ProjectionBatchLimit,
    ) -> Result<RefreshReport, RefreshFailure> {
        let mut report = RefreshReport::default();
        if requests.len() > usize::from(limit.get()) {
            return Err(RefreshFailure {
                report,
                error: CacheReadError::BatchLimitExceeded,
            });
        }
        for request in requests {
            report.attempted += 1;
            match self.fetch(request).await {
                Ok((read, stored)) => {
                    if stored {
                        report.stored += 1;
                    } else if read.value.is_none() {
                        report.missing += 1;
                    } else {
                        report.uncached += 1;
                    }
                }
                Err(error) => return Err(RefreshFailure { report, error }),
            }
        }
        Ok(report)
    }
    /// Local resident count after expiry; never a durable scheduler count.
    pub fn entry_count(&self) -> usize {
        let mut state = self.lock();
        let now = self.clock.elapsed();
        state.observe(now);
        while let Some(recency) = state.expired(now) {
            state.evict(recency);
        }
        state.entries.len()
    }
    /// Drop only this process's cache and prevent older in-flight fills.
    pub fn clear(&self) {
        self.lock().invalidate();
    }
}
