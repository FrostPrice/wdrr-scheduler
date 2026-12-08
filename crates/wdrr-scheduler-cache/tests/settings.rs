use std::time::Duration;
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
#[test]
fn explicit_capacity_ttl_timeout_and_batch_bounds_are_validated() {
    let second = Duration::from_secs(1);
    assert_eq!(
        MemoryCacheSettings::new(0, second, second),
        Err(CacheSettingsError::InvalidCapacity)
    );
    for ttl in [Duration::ZERO, Duration::MAX] {
        assert_eq!(
            MemoryCacheSettings::new(1, ttl, second),
            Err(CacheSettingsError::InvalidTtl)
        );
    }
    for timeout in [Duration::ZERO, Duration::MAX] {
        assert_eq!(
            MemoryCacheSettings::new(1, second, timeout),
            Err(CacheSettingsError::InvalidTimeout)
        );
    }
    let settings = MemoryCacheSettings::new(2, Duration::from_nanos(1), second).unwrap();
    assert_eq!(settings.capacity(), 2);
    assert_eq!(settings.ttl(), Duration::from_nanos(1));
    assert_eq!(settings.source_timeout(), second);
    assert!(ProjectionBatchLimit::new(0).is_err());
    assert!(ProjectionBatchLimit::new(1001).is_err());
    assert_eq!(ProjectionBatchLimit::new(1000).unwrap().get(), 1000);
}
#[test]
fn version_floors_are_explicit_exact_policy_requests_only() {
    let keys = [
        ProjectionKey::ProviderRate(key()),
        ProjectionKey::ProviderConcurrency(key()),
        ProjectionKey::UnstartedCapacity(key()),
        ProjectionKey::UserRate(
            UserRateScope::NamespaceGlobal.key(&key(), &EffectiveUserId::new("user").unwrap()),
        ),
    ];
    for key in keys {
        let req = ProjectionRequest::with_minimum_version(key.clone(), i64::MAX as u64).unwrap();
        assert_eq!(req.key(), &key);
        assert_eq!(req.minimum_version(), Some(i64::MAX as u64));
        for invalid in [0, u64::MAX] {
            assert_eq!(
                ProjectionRequest::with_minimum_version(key.clone(), invalid),
                Err(CacheReadError::InvalidVersionFloor)
            );
        }
    }
    for key in [
        ProjectionKey::PartitionHealth(key()),
        ProjectionKey::ActiveQueues {
            partition: key(),
            page: ActiveQueuePage::new(None, 1).unwrap(),
        },
        ProjectionKey::Wake {
            partition: key(),
            limit: EligibilityLimit::new(1).unwrap(),
        },
    ] {
        assert_eq!(
            ProjectionRequest::with_minimum_version(key.clone(), 1),
            Err(CacheReadError::InvalidVersionFloor)
        );
        assert_eq!(ProjectionRequest::new(key).minimum_version(), None);
    }
}
#[test]
fn standard_clock_exposes_local_elapsed_time_and_failures_stay_sanitized() {
    let clock = SystemMonotonicClock::new();
    let port: &dyn MonotonicClock = &clock;
    let before = port.elapsed();
    assert!(port.elapsed() >= before);
    assert_eq!(
        CacheReadError::Source(InspectionError::Unavailable).to_string(),
        "projection source read failed"
    );
    let failure = RefreshFailure {
        report: RefreshReport::default(),
        error: CacheReadError::SourceTimeout,
    };
    assert_eq!(
        failure.to_string(),
        "projection refresh stopped: projection source read timed out"
    );
}

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
