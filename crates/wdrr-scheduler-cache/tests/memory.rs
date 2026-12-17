use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
#[derive(Default)]
struct Clock(AtomicU64);
impl Clock {
    fn set(&self, n: u64) {
        self.0.store(n, Ordering::SeqCst);
    }
}
impl MonotonicClock for Clock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}
struct Source {
    answers: Mutex<VecDeque<Result<Option<ProjectionValue>, InspectionError>>>,
    calls: AtomicUsize,
}
impl Source {
    fn new(answers: Vec<Result<Option<ProjectionValue>, InspectionError>>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into()),
            calls: AtomicUsize::new(0),
        })
    }
}
impl ProjectionSource for Source {
    fn load<'a>(&'a self, _: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.answers
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected source read")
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
fn cache(
    source: Arc<dyn ProjectionSource>,
    clock: Arc<Clock>,
    capacity: u32,
    bytes: usize,
) -> MemoryProjectionCache {
    MemoryProjectionCache::new(
        source,
        clock,
        ProjectionCodec::new("deployment", CacheEntryLimit::new(bytes).unwrap()).unwrap(),
        MemoryCacheSettings::new(capacity, Duration::from_nanos(10), Duration::from_secs(1))
            .unwrap(),
    )
    .unwrap()
}
#[tokio::test]
async fn source_then_memory_remaining_residency_and_exact_expiry() {
    let source = Source::new(vec![Ok(Some(value(1))), Ok(Some(value(2)))]);
    let clock = Arc::new(Clock::default());
    let cache = cache(source.clone(), clock.clone(), 2, 4096);
    let r = request("provider");
    let first = cache.read(&r).await.unwrap();
    assert_eq!(first.origin, ProjectionOrigin::Source);
    assert_eq!(first.remaining_ttl, None);
    clock.set(6);
    let hit = cache.read(&r).await.unwrap();
    assert_eq!(hit.origin, ProjectionOrigin::Memory);
    assert_eq!(hit.remaining_ttl, Some(Duration::from_nanos(4)));
    assert_eq!(hit.value, Some(value(1)));
    clock.set(10);
    assert_eq!(cache.entry_count(), 0);
    let fresh = cache.read(&r).await.unwrap();
    assert_eq!(fresh.origin, ProjectionOrigin::Source);
    assert_eq!(fresh.value, Some(value(2)));
    assert_eq!(source.calls.load(Ordering::SeqCst), 2);
}
#[tokio::test]
async fn exact_capacity_lru_and_explicit_loss_fall_back_to_source() {
    let source = Source::new(vec![Ok(Some(value(1))); 5]);
    let cache = cache(source.clone(), Arc::new(Clock::default()), 2, 4096);
    for name in ["a", "b", "a", "c"] {
        cache.read(&request(name)).await.unwrap();
    }
    assert_eq!(source.calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        cache.read(&request("a")).await.unwrap().origin,
        ProjectionOrigin::Memory
    );
    assert_eq!(
        cache.read(&request("b")).await.unwrap().origin,
        ProjectionOrigin::Source
    );
    assert_eq!(cache.entry_count(), 2);
    cache.clear();
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&request("b")).await.unwrap().origin,
        ProjectionOrigin::Source
    );
}
#[tokio::test]
async fn version_floor_misses_old_cache_and_refuses_old_source() {
    let source = Source::new(vec![
        Ok(Some(value(1))),
        Ok(Some(value(1))),
        Ok(Some(value(2))),
    ]);
    let cache = cache(source.clone(), Arc::new(Clock::default()), 2, 4096);
    let r = request("provider");
    cache.read(&r).await.unwrap();
    let floor = ProjectionRequest::with_minimum_version(r.key().clone(), 2).unwrap();
    assert_eq!(
        cache.read(&floor).await,
        Err(CacheReadError::SourceVersionTooOld)
    );
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(cache.read(&floor).await.unwrap().value, Some(value(2)));
    assert_eq!(
        cache.read(&floor).await.unwrap().origin,
        ProjectionOrigin::Memory
    );
    assert_eq!(source.calls.load(Ordering::SeqCst), 3);
}
#[tokio::test]
async fn missing_errors_and_invalid_source_never_become_cached_success() {
    let source = Source::new(vec![
        Ok(None),
        Err(InspectionError::Unavailable),
        Ok(Some(value(0))),
        Ok(Some(value(3))),
    ]);
    let cache = cache(source.clone(), Arc::new(Clock::default()), 2, 4096);
    let r = request("provider");
    let missing = cache.read(&r).await.unwrap();
    assert_eq!(missing.value, None);
    assert_eq!(missing.origin, ProjectionOrigin::Source);
    assert_eq!(
        cache.read(&r).await,
        Err(CacheReadError::Source(InspectionError::Unavailable))
    );
    assert!(matches!(
        cache.read(&r).await,
        Err(CacheReadError::Source(_))
    ));
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(cache.read(&r).await.unwrap().value, Some(value(3)));
}
#[tokio::test]
async fn oversized_projection_still_returns_successful_source() {
    let source = Source::new(vec![Ok(Some(value(1)))]);
    let tiny = cache(source, Arc::new(Clock::default()), 2, 1);
    assert_eq!(
        tiny.read(&request("p")).await.unwrap().value,
        Some(value(1))
    );
    assert_eq!(tiny.entry_count(), 0);
}
#[tokio::test]
async fn clock_regression_invalidates_residents() {
    let source = Source::new(vec![Ok(Some(value(1))), Ok(Some(value(2)))]);
    let clock = Arc::new(Clock::default());
    clock.set(100);
    let cache = cache(source, clock.clone(), 2, 4096);
    cache.read(&request("p")).await.unwrap();
    clock.set(90);
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&request("p")).await.unwrap().value,
        Some(value(2))
    );
}
#[tokio::test]
async fn refresh_is_bounded_bypasses_hits_and_preserves_prior_cache_commits() {
    let source = Source::new(vec![
        Ok(Some(value(1))),
        Ok(Some(value(2))),
        Err(InspectionError::Unavailable),
    ]);
    let cache = cache(source.clone(), Arc::new(Clock::default()), 3, 4096);
    let a = request("a");
    let b = request("b");
    let requests = [a.clone(), b.clone()];
    let failure = cache
        .refresh(&requests, ProjectionBatchLimit::new(1).unwrap())
        .await
        .unwrap_err();
    assert_eq!(failure.report, RefreshReport::default());
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
    cache.read(&a).await.unwrap();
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
    assert_eq!(cache.read(&a).await.unwrap().value, Some(value(2)));
    assert_eq!(source.calls.load(Ordering::SeqCst), 3);
}
#[tokio::test]
async fn refresh_missing_evicts_without_negative_caching_and_reports_oversize() {
    let source = Source::new(vec![Ok(Some(value(1))), Ok(None), Ok(Some(value(2)))]);
    let cache = cache(source, Arc::new(Clock::default()), 2, 4096);
    let r = request("a");
    cache.read(&r).await.unwrap();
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
            stored: 0,
            uncached: 0,
            missing: 1
        }
    );
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(cache.read(&r).await.unwrap().value, Some(value(2)));
    let tiny = crate::cache(
        Source::new(vec![Ok(Some(value(1)))]),
        Arc::new(Clock::default()),
        1,
        1,
    );
    assert_eq!(
        tiny.refresh(&[r], ProjectionBatchLimit::new(1).unwrap())
            .await
            .unwrap(),
        RefreshReport {
            attempted: 1,
            stored: 0,
            uncached: 1,
            missing: 0
        }
    );
}
struct PendingSource {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
    dropped: AtomicUsize,
}
struct DropRead<'a>(&'a AtomicUsize);
impl Drop for DropRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl ProjectionSource for PendingSource {
    fn load<'a>(&'a self, _: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>> {
        Box::pin(async move {
            let ordinal = self.calls.fetch_add(1, Ordering::SeqCst);
            if ordinal == 0 {
                let _drop = DropRead(&self.dropped);
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(Some(value(ordinal as u64 + 1)))
        })
    }
}
fn pending_source() -> Arc<PendingSource> {
    Arc::new(PendingSource {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        calls: AtomicUsize::new(0),
        dropped: AtomicUsize::new(0),
    })
}
#[tokio::test(start_paused = true)]
async fn delayed_poll_after_timeout_does_not_publish_a_ready_source_result() {
    let source = pending_source();
    let cache = cache(source.clone(), Arc::new(Clock::default()), 2, 4096);
    let key = request("p");
    let (result, ()) = tokio::join!(
        biased;
        cache.read(&key),
        async {
            source.entered.notified().await;
            source.release.notify_one();
            tokio::time::advance(Duration::from_secs(2)).await;
        }
    );
    assert_eq!(result, Err(CacheReadError::SourceTimeout));
    assert_eq!(source.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(cache.entry_count(), 0);
}
#[tokio::test(start_paused = true)]
async fn source_timeout_drops_future_without_background_fill() {
    let source = pending_source();
    let cache = cache(source.clone(), Arc::new(Clock::default()), 2, 4096);
    assert_eq!(
        cache.read(&request("p")).await,
        Err(CacheReadError::SourceTimeout)
    );
    assert_eq!(source.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&request("p")).await.unwrap().value,
        Some(value(2))
    );
}
#[tokio::test]
async fn regression_observed_during_source_read_prevents_old_generation_fill() {
    let source = pending_source();
    let clock = Arc::new(Clock::default());
    clock.set(100);
    let cache = Arc::new(cache(source.clone(), clock.clone(), 2, 4096));
    let reader = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.read(&request("p")).await })
    };
    source.entered.notified().await;
    clock.set(90);
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&request("p")).await.unwrap().value,
        Some(value(2))
    );
    source.release.notify_one();
    assert_eq!(reader.await.unwrap().unwrap().value, Some(value(1)));
    let retained = cache.read(&request("p")).await.unwrap();
    assert_eq!(retained.origin, ProjectionOrigin::Memory);
    assert_eq!(retained.value, Some(value(2)));
}
struct OverflowClock;
impl MonotonicClock for OverflowClock {
    fn elapsed(&self) -> Duration {
        Duration::MAX
    }
}
#[tokio::test]
async fn expiry_addition_overflow_skips_cache_publication() {
    let cache = MemoryProjectionCache::new(
        Source::new(vec![Ok(Some(value(1)))]),
        Arc::new(OverflowClock),
        ProjectionCodec::new("deployment", CacheEntryLimit::new(4096).unwrap()).unwrap(),
        MemoryCacheSettings::new(1, Duration::from_secs(1), Duration::from_secs(1)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        cache.read(&request("p")).await.unwrap().value,
        Some(value(1))
    );
    assert_eq!(cache.entry_count(), 0);
}

#[tokio::test]
async fn explicit_clear_invalidates_in_flight_publications() {
    let source = pending_source();
    let cache = Arc::new(cache(source.clone(), Arc::new(Clock::default()), 2, 4096));
    let reader = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.read(&request("p")).await })
    };
    source.entered.notified().await;
    cache.clear();
    source.release.notify_one();
    assert_eq!(reader.await.unwrap().unwrap().value, Some(value(1)));
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(
        cache.read(&request("p")).await.unwrap().value,
        Some(value(2))
    );
}
#[tokio::test]
async fn cancellation_drops_source_without_cache_publication() {
    let source = pending_source();
    let cache = Arc::new(cache(source.clone(), Arc::new(Clock::default()), 2, 4096));
    let reader = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.read(&request("p")).await })
    };
    source.entered.notified().await;
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    assert_eq!(source.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(cache.entry_count(), 0);
}
#[tokio::test]
async fn residency_starts_after_source_read() {
    let source = pending_source();
    let clock = Arc::new(Clock::default());
    let cache = Arc::new(cache(source.clone(), clock.clone(), 2, 4096));
    let reader = {
        let cache = cache.clone();
        tokio::spawn(async move { cache.read(&request("p")).await })
    };
    source.entered.notified().await;
    clock.set(100);
    source.release.notify_one();
    assert_eq!(
        reader.await.unwrap().unwrap().origin,
        ProjectionOrigin::Source
    );
    let hit = cache.read(&request("p")).await.unwrap();
    assert_eq!(hit.remaining_ttl, Some(Duration::from_nanos(10)));
    clock.set(110);
    assert_eq!(cache.entry_count(), 0);
}

#[tokio::test]
async fn expired_recent_hit_is_evicted_before_live_lru_and_expiry_tracks_hits() {
    let source = Source::new(vec![Ok(Some(value(1))); 3]);
    let clock = Arc::new(Clock::default());
    let cache = cache(source.clone(), clock.clone(), 2, 4096);
    cache.read(&request("a")).await.unwrap();
    clock.set(5);
    cache.read(&request("b")).await.unwrap();
    for _ in 0..100 {
        assert_eq!(
            cache.read(&request("a")).await.unwrap().origin,
            ProjectionOrigin::Memory
        );
    }
    clock.set(10);
    cache.read(&request("c")).await.unwrap();
    assert_eq!(
        cache.read(&request("b")).await.unwrap().origin,
        ProjectionOrigin::Memory
    );
    assert_eq!(cache.entry_count(), 2);
    clock.set(15);
    assert_eq!(cache.entry_count(), 1);
    clock.set(20);
    assert_eq!(cache.entry_count(), 0);
    assert_eq!(source.calls.load(Ordering::SeqCst), 3);
}
