#![cfg(feature = "redis")]
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use testcontainers_modules::{
    redis::Redis,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
#[derive(Default)]
struct Source {
    version: AtomicU64,
    missing: AtomicBool,
    unavailable: AtomicBool,
    calls: AtomicUsize,
}
impl Source {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            version: AtomicU64::new(1),
            ..Self::default()
        })
    }
}
impl ProjectionSource for Source {
    fn load<'a>(&'a self, key: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.unavailable.load(Ordering::SeqCst)
                || matches!(key, ProjectionKey::ProviderRate(p) if p.provider.as_str() == "fail")
            {
                return Err(InspectionError::Unavailable);
            }
            if self.missing.load(Ordering::SeqCst) {
                return Ok(None);
            }
            Ok(Some(value(self.version.load(Ordering::SeqCst))))
        })
    }
}
fn request(name: &str) -> ProjectionRequest {
    ProjectionRequest::new(ProjectionKey::ProviderRate(PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new(name).unwrap(),
    )))
}
fn value(version: u64) -> ProjectionValue {
    ProjectionValue::ProviderRate(ProviderRateSnapshot {
        rate: ProviderRateLimit::new(Duration::from_secs(1)).unwrap(),
        version,
        last_authorized_start_at: None,
        next_slot_at: None,
    })
}
fn codec() -> ProjectionCodec {
    ProjectionCodec::new("deployment", CacheEntryLimit::new(4096).unwrap()).unwrap()
}
async fn fixture(
    ttl: Duration,
) -> (
    ContainerAsync<Redis>,
    redis::Client,
    Arc<RedisProjectionStore>,
) {
    let container = Redis::default()
        .with_tag("7.4-alpine")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let client = redis::Client::open(format!("redis://{host}:{port}/")).unwrap();
    let store = Arc::new(RedisProjectionStore::new(
        client.clone(),
        RedisCacheSettings::new(ttl, Duration::from_millis(200), Duration::from_millis(200))
            .unwrap(),
    ));
    (container, client, store)
}
fn cache(source: Arc<Source>, store: Arc<RedisProjectionStore>) -> MemoryProjectionCache {
    MemoryProjectionCache::new(
        source,
        Arc::new(SystemMonotonicClock::new()),
        codec(),
        MemoryCacheSettings::new(3, Duration::from_secs(30), Duration::from_secs(1)).unwrap(),
    )
    .unwrap()
    .with_redis_store(store)
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn source_redis_memory_provenance_promotion_and_real_expiry() {
    let (_container, _client, store) = fixture(Duration::from_millis(300)).await;
    let source = Source::new();
    let cache = cache(source.clone(), store.clone());
    let r = request("a");
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Source
    );
    cache.clear();
    let redis = cache.read(&r).await.unwrap();
    assert_eq!(redis.origin, ProjectionOrigin::Redis);
    let ttl = redis.remaining_ttl.unwrap();
    assert!(ttl > Duration::ZERO && ttl < Duration::from_millis(300));
    let memory = cache.read(&r).await.unwrap();
    assert_eq!(memory.origin, ProjectionOrigin::Memory);
    assert!(memory.remaining_ttl.unwrap() <= ttl);
    // A coarser application clock may not tick during a short Redis TTL.
    // L1 promotion must still honor the Redis deadline.
    let coarse = MemoryProjectionCache::new(
        source.clone(),
        Arc::new(FixedClock(Duration::ZERO)),
        codec(),
        MemoryCacheSettings::new(1, Duration::from_secs(30), Duration::from_secs(1)).unwrap(),
    )
    .unwrap()
    .with_redis_store(store);
    let promoted = coarse.read(&r).await.unwrap();
    assert_eq!(promoted.origin, ProjectionOrigin::Redis);
    let hit = coarse.read(&r).await.unwrap();
    assert_eq!(hit.origin, ProjectionOrigin::Memory);
    assert!(hit.remaining_ttl <= promoted.remaining_ttl);
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    // Promotion must not extend the 300ms Redis residency to the 30s L1 TTL.
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(coarse.entry_count(), 0);
    source.version.store(2, Ordering::SeqCst);
    let fresh = cache.read(&r).await.unwrap();
    assert_eq!(fresh.origin, ProjectionOrigin::Source);
    assert_eq!(fresh.value, Some(value(2)));
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn corrupt_wrong_identity_oversized_persistent_and_old_version_entries_fall_back() {
    let (_container, client, store) = fixture(Duration::from_secs(3)).await;
    let source = Source::new();
    let cache = cache(source.clone(), store.clone());
    let r = request("a");
    let codec = codec();
    let id = codec.identity(r.key()).unwrap();
    let mut raw = client.get_multiplexed_async_connection().await.unwrap();
    let wrong = codec.encode(request("b").key(), &value(9)).unwrap();
    let mut positional: serde_json::Value =
        serde_json::from_slice(&codec.encode(r.key(), &value(9)).unwrap()).unwrap();
    let data = &mut positional["value"]["data"];
    *data = serde_json::json!([data["rate"], data["version"], null, null]);
    for bytes in [
        b"bad json".to_vec(),
        wrong,
        vec![b'x'; 4097],
        serde_json::to_vec(&positional).unwrap(),
    ] {
        redis::cmd("SET")
            .arg(id.storage_key())
            .arg(bytes)
            .arg("PX")
            .arg(3000)
            .query_async::<()>(&mut raw)
            .await
            .unwrap();
        cache.clear();
        let result = cache.read(&r).await.unwrap();
        assert_eq!(result.origin, ProjectionOrigin::Source);
        assert_eq!(result.value, Some(value(1)));
    }
    redis::cmd("SET")
        .arg(id.storage_key())
        .arg(codec.encode(r.key(), &value(9)).unwrap())
        .query_async::<()>(&mut raw)
        .await
        .unwrap();
    cache.clear();
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Source
    );
    let floor = ProjectionRequest::with_minimum_version(r.key().clone(), 2).unwrap();
    cache.clear();
    assert_eq!(
        cache.read(&floor).await,
        Err(CacheReadError::SourceVersionTooOld)
    );
    source.version.store(2, Ordering::SeqCst);
    assert_eq!(cache.read(&floor).await.unwrap().value, Some(value(2)));
    cache.clear();
    assert_eq!(
        cache.read(&floor).await.unwrap().origin,
        ProjectionOrigin::Redis
    );
    // The opposite promotion bound: a shorter L1 residency also wins.
    let short = MemoryProjectionCache::new(
        source.clone(),
        Arc::new(FixedClock(Duration::ZERO)),
        codec.clone(),
        MemoryCacheSettings::new(1, Duration::from_millis(100), Duration::from_secs(1)).unwrap(),
    )
    .unwrap()
    .with_redis_store(store.clone());
    assert_eq!(
        short.read(&floor).await.unwrap().origin,
        ProjectionOrigin::Redis
    );
    let promoted = short.read(&floor).await.unwrap();
    assert_eq!(promoted.origin, ProjectionOrigin::Memory);
    assert!(promoted.remaining_ttl.unwrap() <= Duration::from_millis(100));
    tokio::time::sleep(Duration::from_millis(110)).await;
    assert_eq!(short.entry_count(), 0);
    source.unavailable.store(true, Ordering::SeqCst);
    cache.clear();
    store.remove(&id).await.unwrap();
    assert_eq!(
        cache.read(&r).await,
        Err(CacheReadError::Source(InspectionError::Unavailable))
    );
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn bounded_refresh_rebuild_exact_loss_missing_and_outage_preserve_source_semantics() {
    let (container, _client, store) = fixture(Duration::from_secs(3)).await;
    let source = Source::new();
    let cache = cache(source.clone(), store.clone());
    let r = request("a");
    let codec = codec();
    let id = codec.identity(r.key()).unwrap();
    cache.read(&r).await.unwrap();
    source.version.store(2, Ordering::SeqCst);
    let report = cache
        .refresh(
            std::slice::from_ref(&r),
            ProjectionBatchLimit::new(1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        report,
        RefreshReport {
            attempted: 1,
            stored: 1,
            uncached: 0,
            missing: 0
        }
    );
    cache.clear();
    let rebuilt = cache.read(&r).await.unwrap();
    assert_eq!(rebuilt.origin, ProjectionOrigin::Redis);
    assert_eq!(rebuilt.value, Some(value(2)));
    store.remove(&id).await.unwrap();
    cache.clear();
    source.version.store(3, Ordering::SeqCst);
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Source
    );
    source.missing.store(true, Ordering::SeqCst);
    assert_eq!(
        cache
            .refresh(
                std::slice::from_ref(&r),
                ProjectionBatchLimit::new(1).unwrap()
            )
            .await
            .unwrap()
            .missing,
        1
    );
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(store.read(&id, codec.entry_limit()).await.unwrap(), None);
    source.missing.store(false, Ordering::SeqCst);
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Source
    );
    container.stop().await.unwrap();
    cache.clear();
    source.version.store(4, Ordering::SeqCst);
    let fallback = cache.read(&r).await.unwrap();
    assert_eq!(fallback.origin, ProjectionOrigin::Source);
    assert_eq!(fallback.value, Some(value(4)));
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Memory
    );
    let requests = [r.clone(), request("fail")];
    let failure = cache
        .refresh(&requests, ProjectionBatchLimit::new(2).unwrap())
        .await
        .unwrap_err();
    assert_eq!(
        failure.report,
        RefreshReport {
            attempted: 2,
            stored: 1,
            uncached: 0,
            missing: 0
        }
    );
    assert_eq!(
        failure.error,
        CacheReadError::Source(InspectionError::Unavailable)
    );
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Memory
    );
    source.unavailable.store(true, Ordering::SeqCst);
    cache.clear();
    assert_eq!(
        cache.read(&r).await,
        Err(CacheReadError::Source(InspectionError::Unavailable))
    );
}

struct FixedClock(Duration);
impl MonotonicClock for FixedClock {
    fn elapsed(&self) -> Duration {
        self.0
    }
}
#[tokio::test]
#[ignore = "requires Docker for a disposable Redis fixture"]
async fn redis_only_publication_counts_as_stored_and_oversized_source_is_uncached() {
    let (_container, _client, store) = fixture(Duration::from_secs(3)).await;
    let source = Source::new();
    let cache = MemoryProjectionCache::new(
        source.clone(),
        Arc::new(FixedClock(Duration::MAX)),
        codec(),
        MemoryCacheSettings::new(1, Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
    )
    .unwrap()
    .with_redis_store(store.clone());
    let r = request("a");
    let report = cache
        .refresh(
            std::slice::from_ref(&r),
            ProjectionBatchLimit::new(1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(report.stored, 1);
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&r).await.unwrap().origin,
        ProjectionOrigin::Redis
    );
    let tiny = MemoryProjectionCache::new(
        source,
        Arc::new(SystemMonotonicClock::new()),
        ProjectionCodec::new("deployment", CacheEntryLimit::new(1).unwrap()).unwrap(),
        MemoryCacheSettings::new(1, Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
    )
    .unwrap()
    .with_redis_store(store);
    let result = tiny.read(&r).await.unwrap();
    assert_eq!(result.origin, ProjectionOrigin::Source);
    assert_eq!(result.value, Some(value(1)));
    assert_eq!(tiny.entry_count(), 0);
    let report = tiny
        .refresh(&[r], ProjectionBatchLimit::new(1).unwrap())
        .await
        .unwrap();
    assert_eq!(report.uncached, 1);
    assert_eq!(report.stored, 0);
}
