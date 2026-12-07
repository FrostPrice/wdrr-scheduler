//! Use projection contracts as an application, without a database/cache client.
use std::{
    num::NonZeroU32,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::{Duration, SystemTime},
};
use wdrr_scheduler_cache::*;
use wdrr_scheduler_core::*;
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
fn ready_page() -> ActiveQueueSnapshot {
    let observed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    let mut queues = Vec::new();
    for ordinal in 1..=6 {
        queues.push(UserQueueSummary {
            partition: key(),
            effective_user: EffectiveUserId::new(format!("user-{ordinal}")).unwrap(),
            ring_position: ordinal,
            weight: Weight::new(1).unwrap(),
            deficit: 2,
            visit_funded: true,
            pending_count: 1,
            held: ordinal == 5,
            head: Some(HeadJobSummary {
                id: JobId::new(format!("job-{ordinal}")).unwrap(),
                sequence: 1,
                cost: JobCost::new(1).unwrap(),
                state: match ordinal {
                    2 => StoredJobState::RetryWait,
                    4 => StoredJobState::Leased,
                    _ => StoredJobState::Pending,
                },
                ready_at: SystemTime::UNIX_EPOCH
                    + Duration::from_secs(if ordinal == 3 { 11 } else { 1 }),
                expires_at: SystemTime::UNIX_EPOCH
                    + Duration::from_secs(if ordinal == 6 { 10 } else { 20 }),
            }),
        });
    }
    ActiveQueueSnapshot {
        observed_at,
        queues,
        next_after_ring_position: Some(6),
    }
}
fn health(partition: PartitionKey) -> PartitionHealth {
    PartitionHealth {
        partition: PartitionSummary {
            key: partition,
            mode: PartitionMode::Active,
            user_rate_scope: UserRateScope::ProviderOnly,
            pending_count: 0,
            max_pending: 10,
            max_user_pending: 10,
            in_flight: 0,
            max_in_flight: 2,
            unstarted: 0,
            max_unstarted: 1,
            coordinator_fence: None,
            coordinator_expires_at: None,
        },
        observed_at: SystemTime::UNIX_EPOCH,
        coordinator_owner: None,
        coordinator_status: CoordinatorStatus::Unowned,
        provider_start_interval: Duration::from_micros(1),
        provider_next_slot_at: None,
        provider_rate_version: 1,
        provider_concurrency_version: 1,
        unstarted_capacity_version: 1,
        dispatch_blockers: vec![PartitionDispatchBlock::NoPendingWork],
    }
}
fn poll<T>(mut future: InspectionFuture<'_, T>) -> Result<T, InspectionError> {
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(r) => r,
        Poll::Pending => panic!("synthetic source yielded"),
    }
}
#[derive(Default)]
struct Ports {
    calls: Mutex<Vec<ProjectionKey>>,
    missing: bool,
    error: Option<InspectionError>,
    bad_version: bool,
}
macro_rules! port {
    ($port:ident,$method:ident,($($name:ident:$ty:ty),+),$out:ty,$key:expr,$value:expr)=>{
        impl $port for Ports {
            fn $method<'a>(&'a self,$($name:$ty),+)->InspectionFuture<'a,Option<$out>> {
                Box::pin(async move {
                    self.calls.lock().unwrap().push($key);
                    if let Some(e)=self.error {return Err(e);}
                    if self.missing {return Ok(None);}
                    Ok(Some($value))
                })
            }
        }
    }
}
impl ProviderRateInspectionRepository for Ports {
    fn provider_rate<'a>(
        &'a self,
        k: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<ProviderRateSnapshot>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(ProjectionKey::ProviderRate(k.clone()));
            if let Some(error) = self.error {
                return Err(error);
            }
            if self.missing {
                return Ok(None);
            }
            Ok(Some(ProviderRateSnapshot {
                rate: ProviderRateLimit::new(Duration::from_micros(1)).unwrap(),
                version: if self.bad_version { 0 } else { 1 },
                last_authorized_start_at: None,
                next_slot_at: None,
            }))
        })
    }
}

port!(UserRateInspectionRepository,user_rate,(k:&'a UserRateKey),UserRateSnapshot,ProjectionKey::UserRate(k.clone()),UserRateSnapshot {rate:UserRateLimit::new(Duration::from_micros(1)).unwrap(),version:1,last_authorized_start_at:None,next_slot_at:None});
port!(ProviderConcurrencyInspectionRepository,provider_concurrency,(k:&'a PartitionKey),ProviderConcurrencySnapshot,ProjectionKey::ProviderConcurrency(k.clone()),ProviderConcurrencySnapshot {max_in_flight:NonZeroU32::new(2).unwrap(),max_unstarted:NonZeroU32::new(1).unwrap(),in_flight:3,unstarted:1,version:1});
port!(UnstartedCapacityInspectionRepository,unstarted_capacity,(k:&'a PartitionKey),UnstartedCapacitySnapshot,ProjectionKey::UnstartedCapacity(k.clone()),UnstartedCapacitySnapshot {max_in_flight:NonZeroU32::new(2).unwrap(),max_unstarted:NonZeroU32::new(1).unwrap(),in_flight:3,unstarted:1,version:1});
port!(PartitionHealthInspectionRepository,partition_health,(k:&'a PartitionKey),PartitionHealth,ProjectionKey::PartitionHealth(k.clone()),health(k.clone()));
port!(ActiveQueueInspectionRepository,active_queues,(k:&'a PartitionKey,p:&'a ActiveQueuePage),ActiveQueueSnapshot,ProjectionKey::ActiveQueues {partition:k.clone(),page:p.clone()},ActiveQueueSnapshot {observed_at:SystemTime::UNIX_EPOCH,queues:vec![],next_after_ring_position:None});
port!(PartitionWakeInspectionRepository,partition_wake_hint,(k:&'a PartitionKey,l:EligibilityLimit),PartitionWakeHint,ProjectionKey::Wake {partition:k.clone(),limit:l},PartitionWakeHint {observed_at:SystemTime::UNIX_EPOCH,sampled_count:0,complete:true,next_timed_opportunity_at:None});
fn repositories(p: &Arc<Ports>) -> ProjectionRepositories {
    ProjectionRepositories {
        provider_rate: p.clone(),
        user_rate: p.clone(),
        provider_concurrency: p.clone(),
        unstarted_capacity: p.clone(),
        health: p.clone(),
        queues: p.clone(),
        wake: p.clone(),
    }
}
#[test]
fn source_routes_all_exact_families_and_preserves_shared_scope_and_read_budgets() {
    let p = Arc::new(Ports::default());
    let r = repositories(&p);
    let source: &dyn ProjectionSource = &r;
    let mut keys = vec![
        ProjectionKey::ProviderRate(key()),
        ProjectionKey::ProviderConcurrency(key()),
        ProjectionKey::UnstartedCapacity(key()),
        ProjectionKey::PartitionHealth(key()),
        ProjectionKey::ActiveQueues {
            partition: key(),
            page: ActiveQueuePage::new(Some(11), 2).unwrap(),
        },
        ProjectionKey::Wake {
            partition: key(),
            limit: EligibilityLimit::new(3).unwrap(),
        },
    ];
    let user = EffectiveUserId::new("user").unwrap();
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        keys.push(ProjectionKey::UserRate(scope.key(&key(), &user)));
    }
    for k in &keys {
        let v = poll(source.load(k)).unwrap().unwrap();
        v.validate_for(k).unwrap();
    }
    assert_eq!(*p.calls.lock().unwrap(), keys);
}
#[test]
fn source_missing_and_failures_are_not_fabricated_as_success() {
    for error in [
        None,
        Some(InspectionError::Unavailable),
        Some(InspectionError::InconsistentState),
    ] {
        let p = Arc::new(Ports {
            missing: true,
            error,
            ..Ports::default()
        });
        let r = repositories(&p);
        let result = poll(r.load(&ProjectionKey::ProviderRate(key())));
        assert_eq!(
            result,
            match error {
                None => Ok(None),
                Some(e) => Err(e),
            }
        );
    }
}
#[test]
fn provisional_candidates_exclude_held_leased_future_and_expired_heads_without_mutation() {
    let page = ready_page();
    let value = ProjectionValue::ActiveQueues(page.clone());
    let before = value.clone();
    let hints = value
        .candidate_hints(&ProjectionKey::ActiveQueues {
            partition: key(),
            page: ActiveQueuePage::new(None, 6).unwrap(),
        })
        .unwrap();
    assert_eq!(hints.observed_at, page.observed_at);
    assert_eq!(hints.examined_count, 6);
    assert_eq!(hints.next_after_ring_position, Some(6));
    assert_eq!(
        hints
            .heads
            .iter()
            .map(|h| h.job_id.as_str())
            .collect::<Vec<_>>(),
        ["job-1", "job-2"]
    );
    assert_eq!(value, before);
}
#[test]
fn projection_validation_rejects_wrong_families_scopes_limits_and_page_order() {
    let k = ProjectionKey::ActiveQueues {
        partition: key(),
        page: ActiveQueuePage::new(None, 6).unwrap(),
    };
    let original = ready_page();
    for scenario in 0..7 {
        let mut page = original.clone();
        match scenario {
            0 => page.queues.push(page.queues[0].clone()),
            1 => page.queues[1].ring_position = 1,
            2 => page.queues[0].partition.provider = ProviderId::new("other").unwrap(),
            3 => page.queues[0].head = None,
            4 => page.queues[0].head.as_mut().unwrap().state = StoredJobState::Succeeded,
            5 => page.next_after_ring_position = Some(5),
            6 => page.queues[0].pending_count = 0,
            _ => unreachable!(),
        }
        assert_eq!(
            ProjectionValue::ActiveQueues(page).validate_for(&k),
            Err(InspectionError::InconsistentState)
        );
    }
    assert_eq!(
        ProjectionValue::ActiveQueues(original).validate_for(&ProjectionKey::ProviderRate(key())),
        Err(InspectionError::InconsistentState)
    );
}
#[test]
fn policy_versions_and_wake_completeness_cannot_claim_unsupported_freshness() {
    let k = ProjectionKey::ProviderRate(key());
    for v in [0, u64::MAX] {
        let p = ProjectionValue::ProviderRate(ProviderRateSnapshot {
            rate: ProviderRateLimit::new(Duration::from_micros(1)).unwrap(),
            version: v,
            last_authorized_start_at: None,
            next_slot_at: None,
        });
        assert_eq!(p.validate_for(&k), Err(InspectionError::InconsistentState));
    }
    let k = ProjectionKey::Wake {
        partition: key(),
        limit: EligibilityLimit::new(2).unwrap(),
    };
    let v = ProjectionValue::Wake(PartitionWakeHint {
        observed_at: SystemTime::UNIX_EPOCH,
        sampled_count: 2,
        complete: false,
        next_timed_opportunity_at: Some(SystemTime::UNIX_EPOCH),
    });
    assert_eq!(v.policy_version(), None);
    assert_eq!(v.validate_for(&k), Err(InspectionError::InconsistentState));
    let p = ProjectionValue::ProviderConcurrency(ProviderConcurrencySnapshot {
        max_in_flight: NonZeroU32::new(2).unwrap(),
        max_unstarted: NonZeroU32::new(1).unwrap(),
        in_flight: 3,
        unstarted: 1,
        version: 9007199254740993,
    });
    assert_eq!(p.policy_version(), Some(9007199254740993));
    p.validate_for(&ProjectionKey::ProviderConcurrency(key()))
        .unwrap();
}

#[test]
fn repository_composition_refuses_malformed_authoritative_adapter_results() {
    let p = Arc::new(Ports {
        bad_version: true,
        ..Ports::default()
    });
    let source = repositories(&p);
    assert_eq!(
        poll(source.load(&ProjectionKey::ProviderRate(key()))),
        Err(InspectionError::InconsistentState)
    );
    assert_eq!(
        *p.calls.lock().unwrap(),
        vec![ProjectionKey::ProviderRate(key())]
    );
}
