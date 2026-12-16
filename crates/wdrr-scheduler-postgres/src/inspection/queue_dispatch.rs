use super::{
    PostgresInspectionRepository, invalid, optional_time, positive_u32, positive_u64,
    queue_summary, required_time,
};
use sqlx::Row;
use std::time::Duration;
use wdrr_scheduler_core::{
    EffectiveUserId, InspectionError, InspectionFuture, PartitionKey, PartitionMode,
    QueueDispatchBlock as Block, QueueDispatchInspectionRepository, QueueDispatchSnapshot,
    UserRateScope, WdrConfig, WdrCredit,
};

impl QueueDispatchInspectionRepository for PostgresInspectionRepository {
    fn queue_dispatch<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<QueueDispatchSnapshot>> {
        Box::pin(async move {
            // Keep the head sequence inside a bounded lateral lookup so a long
            // terminal history cannot turn this diagnostic into a FIFO scan.
            let row = sqlx::query(include_str!("sql/queue_dispatch.sql"))
                .bind(partition.namespace.as_str())
                .bind(partition.tenant.as_str())
                .bind(partition.provider.as_str())
                .bind(user.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(row) = row else {
                return Ok(None);
            };
            decode_dispatch(&row, partition, user).map(Some)
        })
    }
}
pub(super) fn decode_dispatch(
    row: &sqlx::postgres::PgRow,
    partition: &PartitionKey,
    user: &EffectiveUserId,
) -> Result<QueueDispatchSnapshot, InspectionError> {
    let queue = queue_summary(row, partition, user)?;
    let partition_mode = match row.try_get::<&str, _>("mode").map_err(invalid)? {
        "active" => PartitionMode::Active,
        "paused" => PartitionMode::Paused,
        "draining" => PartitionMode::Draining,
        _ => return Err(InspectionError::InconsistentState),
    };
    let user_rate_scope = match row.try_get::<&str, _>("user_rate_scope").map_err(invalid)? {
        "provider" => UserRateScope::ProviderOnly,
        "tenant" => UserRateScope::TenantGlobal,
        "namespace" => UserRateScope::NamespaceGlobal,
        _ => return Err(InspectionError::InconsistentState),
    };
    let observed_at = required_time(row, "observed_at")?;
    let provider_next_slot_at = optional_time(row, "provider_next_slot_at")?;
    let user_next_allowed_at = optional_time(row, "user_next_allowed_at")?;
    let in_flight = positive_u32(row.try_get("in_flight").map_err(invalid)?)?;
    let max_in_flight = positive_u32(row.try_get("max_in_flight").map_err(invalid)?)?;
    let unstarted = positive_u32(row.try_get("unstarted").map_err(invalid)?)?;
    let max_unstarted = positive_u32(row.try_get("max_unstarted").map_err(invalid)?)?;
    if max_in_flight == 0 || max_unstarted == 0 {
        return Err(InspectionError::InconsistentState);
    }
    let config = WdrConfig::new(
        positive_u32(row.try_get("base_quantum").map_err(invalid)?)?,
        positive_u32(row.try_get("max_weight").map_err(invalid)?)?,
        positive_u32(row.try_get("max_job_cost").map_err(invalid)?)?,
        positive_u64(row.try_get("max_deficit").map_err(invalid)?)?,
    )
    .map_err(invalid)?;
    WdrCredit::restore(queue.deficit, queue.visit_funded, config).map_err(invalid)?;
    let quantum = config.quantum_for(queue.weight).map_err(invalid)?.get();
    let provider_start_interval =
        interval(row.try_get("provider_start_interval_us").map_err(invalid)?)?;
    let user_start_interval = interval(row.try_get("user_start_interval_us").map_err(invalid)?)?;
    let stored_user_start_interval = row
        .try_get::<Option<i64>, _>("stored_user_interval_us")
        .map_err(invalid)?
        .map(interval)
        .transpose()?;
    let user_policy_version = row
        .try_get::<Option<i64>, _>("user_policy_version")
        .map_err(invalid)?;
    if user_policy_version.is_some_and(|value| value <= 0) {
        return Err(InspectionError::InconsistentState);
    }
    let mut blockers = Vec::new();
    if partition_mode == PartitionMode::Paused {
        blockers.push(Block::PartitionInactive);
    }
    if queue.held {
        blockers.push(Block::QueueHeld);
    }
    if let Some(head) = &queue.head {
        config.validate_cost(head.cost).map_err(invalid)?;
        if row.try_get::<bool, _>("fifo_leased").map_err(invalid)? {
            blockers.push(Block::HeadLeased);
        }
        if head.ready_at > observed_at {
            blockers.push(Block::NotYetAvailable);
        }
        if head.expires_at <= observed_at {
            blockers.push(Block::BusinessDeadline);
        }
        if row
            .try_get::<bool, _>("cancellation_requested")
            .map_err(invalid)?
        {
            blockers.push(Block::CancellationRequested);
        }
    } else {
        blockers.push(Block::Empty);
    }
    if in_flight >= max_in_flight {
        blockers.push(Block::ProviderConcurrency);
    }
    if unstarted >= max_unstarted {
        blockers.push(Block::UnstartedCapacity);
    }
    if provider_next_slot_at.is_some_and(|value| value > observed_at) {
        blockers.push(Block::ProviderRate);
    }
    if user_next_allowed_at.is_some_and(|value| value > observed_at) {
        blockers.push(Block::UserRate);
    }
    if user_policy_version == Some(1)
        && stored_user_start_interval.is_some_and(|value| value != user_start_interval)
    {
        blockers.push(Block::UserRatePolicyMismatch);
    }
    Ok(QueueDispatchSnapshot {
        queue,
        observed_at,
        partition_mode,
        user_rate_scope,
        provider_start_interval,
        user_start_interval,
        stored_user_start_interval,
        provider_next_slot_at,
        user_next_allowed_at,
        in_flight,
        max_in_flight,
        unstarted,
        max_unstarted,
        quantum,
        max_deficit: config.max_deficit(),
        blockers,
    })
}

fn interval(value: i64) -> Result<Duration, InspectionError> {
    let value = u64::try_from(value).map_err(invalid)?;
    if value == 0 {
        return Err(InspectionError::InconsistentState);
    }
    Ok(Duration::from_micros(value))
}
