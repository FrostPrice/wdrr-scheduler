use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
#[derive(Default)]
struct Clock(AtomicU64);
impl MonotonicClock for Clock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}
struct Source {
    result: Mutex<Result<Option<ProjectionValue>, InspectionError>>,
    calls: Mutex<Vec<ProjectionKey>>,
    stall: bool,
}
impl ProjectionSource for Source {
    fn load<'a>(&'a self, key: &'a ProjectionKey) -> InspectionFuture<'a, Option<ProjectionValue>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(key.clone());
            if self.stall {
                return std::future::pending().await;
            }
            self.result.lock().unwrap().clone()
        })
    }
}
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn hint(complete: bool) -> PartitionWakeHint {
    PartitionWakeHint {
        observed_at: SystemTime::UNIX_EPOCH - Duration::from_nanos(1),
        sampled_count: 1,
        complete,
        next_timed_opportunity_at: complete
            .then_some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
    }
}
fn source(result: Result<Option<ProjectionValue>, InspectionError>, stall: bool) -> Arc<Source> {
    Arc::new(Source {
        result: Mutex::new(result),
        calls: Mutex::default(),
        stall,
    })
}
fn compose(
    source: Arc<Source>,
    clock: Arc<Clock>,
) -> (Arc<MemoryProjectionCache>, CachedPartitionWakeRepository) {
    let cache = Arc::new(
        MemoryProjectionCache::new(
            source,
            clock,
            ProjectionCodec::new("deployment", CacheEntryLimit::new(4096).unwrap()).unwrap(),
            MemoryCacheSettings::new(4, Duration::from_nanos(10), Duration::from_millis(20))
                .unwrap(),
        )
        .unwrap(),
    );
    (cache.clone(), CachedPartitionWakeRepository::new(cache))
}
#[tokio::test]
async fn exact_budget_provenance_and_original_timestamps_survive_cached_advice() {
    let expected = hint(true);
    let source = source(Ok(Some(ProjectionValue::Wake(expected.clone()))), false);
    let clock = Arc::new(Clock::default());
    let (_cache, advice) = compose(source.clone(), clock.clone());
    let limit = EligibilityLimit::new(1).unwrap();
    let first = advice.observation(&key(), limit).await.unwrap();
    assert_eq!(first.origin, ProjectionOrigin::Source);
    assert_eq!(first.value, Some(ProjectionValue::Wake(expected.clone())));
    clock.0.store(4, Ordering::SeqCst);
    let cached = advice.observation(&key(), limit).await.unwrap();
    assert_eq!(cached.origin, ProjectionOrigin::Memory);
    assert_eq!(cached.remaining_ttl, Some(Duration::from_nanos(6)));
    let port: &dyn PartitionWakeInspectionRepository = &advice;
    assert_eq!(
        port.partition_wake_hint(&key(), limit).await.unwrap(),
        Some(expected.clone())
    );
    assert_eq!(source.calls.lock().unwrap().len(), 1);
    // A different bound is a different cache key, never a reused classification.
    advice
        .partition_wake_hint(&key(), EligibilityLimit::new(2).unwrap())
        .await
        .unwrap();
    assert_eq!(source.calls.lock().unwrap().len(), 2);
    clock.0.store(10, Ordering::SeqCst);
    advice.partition_wake_hint(&key(), limit).await.unwrap();
    assert_eq!(source.calls.lock().unwrap().len(), 3);
    assert_eq!(
        source.calls.lock().unwrap()[0],
        ProjectionKey::Wake {
            partition: key(),
            limit
        }
    );
}
#[tokio::test]
async fn incomplete_missing_and_typed_failures_are_not_fabricated_as_complete_advice() {
    let limit = EligibilityLimit::new(1).unwrap();
    for result in [
        Ok(None),
        Ok(Some(ProjectionValue::Wake(hint(false)))),
        Err(InspectionError::InvalidCursor),
        Err(InspectionError::Unavailable),
        Err(InspectionError::InconsistentState),
    ] {
        let expected = result.clone().map(|value| {
            value.map(|v| match v {
                ProjectionValue::Wake(h) => h,
                _ => unreachable!(),
            })
        });
        let (_, advice) = compose(source(result, false), Arc::new(Clock::default()));
        assert_eq!(advice.partition_wake_hint(&key(), limit).await, expected);
    }
    let (_, advice) = compose(
        source(Ok(Some(ProjectionValue::Wake(hint(true)))), true),
        Arc::new(Clock::default()),
    );
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await,
        Err(InspectionError::Unavailable)
    );
}
#[tokio::test]
async fn malformed_source_is_an_error_and_clear_restores_source_advice() {
    let expected = hint(true);
    let source = source(Ok(Some(ProjectionValue::Wake(expected.clone()))), false);
    let (cache, advice) = compose(source.clone(), Arc::new(Clock::default()));
    let limit = EligibilityLimit::new(1).unwrap();
    advice.partition_wake_hint(&key(), limit).await.unwrap();
    *source.result.lock().unwrap() = Err(InspectionError::Unavailable);
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await.unwrap(),
        Some(expected)
    );
    cache.clear();
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await,
        Err(InspectionError::Unavailable)
    );
    let mut invalid = hint(false);
    invalid.next_timed_opportunity_at = Some(SystemTime::UNIX_EPOCH);
    *source.result.lock().unwrap() = Ok(Some(ProjectionValue::Wake(invalid)));
    assert_eq!(
        advice.partition_wake_hint(&key(), limit).await,
        Err(InspectionError::InconsistentState)
    );
}
