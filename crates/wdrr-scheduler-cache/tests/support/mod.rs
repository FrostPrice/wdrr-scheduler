use std::time::{Duration, SystemTime};
use wdrr_scheduler_core::*;
pub fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
pub fn ready_page() -> ActiveQueueSnapshot {
    let observed_at = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
    let mut queues = Vec::new();
    for ordinal in 1..=6 {
        queues.push(UserQueueSummary {
            display_alias: Some(DisplayAlias::new("Sample user").unwrap()),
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
pub fn health(partition: PartitionKey) -> PartitionHealth {
    PartitionHealth {
        partition: PartitionSummary {
            display_alias: Some(DisplayAlias::new("Sample provider").unwrap()),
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
