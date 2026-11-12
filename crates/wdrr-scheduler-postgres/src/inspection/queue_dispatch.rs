use super::{
    PostgresInspectionRepository, invalid, optional_time, positive_u32, positive_u64,
    queue_summary, required_time,
};
use sqlx::Row;
use std::time::Duration;
use wdrr_scheduler_core::{
    EffectiveUserId, InspectionError, InspectionFuture, PartitionKey, PartitionMode,
    QueueDispatchBlock as Block, QueueDispatchInspectionRepository, QueueDispatchSnapshot,
    StoredJobState, UserRateScope, WdrConfig, WdrCredit,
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
            let row = sqlx::query(
                "SELECT q.ring_position, q.weight, q.deficit, q.visit_funded, q.pending_count, q.held, \
                 j.job_id AS head_job_id, j.user_sequence AS head_sequence, j.cost AS head_cost, \
                 j.state AS head_state, j.ready_at AS head_ready_at, j.expires_at AS head_expires_at, \
                 j.cancellation_requested, p.mode, p.user_rate_scope, p.provider_next_slot_at, \
                 p.provider_start_interval_us, p.user_start_interval_us, p.in_flight, p.max_in_flight, \
                 p.unstarted, p.max_unstarted, p.base_quantum, p.max_weight, p.max_job_cost, p.max_deficit, \
                 r.next_allowed_at AS user_next_allowed_at, r.start_interval_us AS stored_user_interval_us, \
                 r.policy_version AS user_policy_version, statement_timestamp() AS observed_at \
                 FROM scheduler_user_queues q JOIN scheduler_partitions p \
                   ON p.namespace = q.namespace AND p.tenant = q.tenant AND p.provider = q.provider \
                 LEFT JOIN LATERAL (SELECT job_id, user_sequence, cost, state, ready_at, expires_at, \
                     cancellation_requested FROM scheduler_jobs \
                   WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider \
                     AND effective_user = q.effective_user AND user_sequence = q.head_sequence \
                   LIMIT 1) j ON true \
                 LEFT JOIN scheduler_user_rates r ON r.scope = p.user_rate_scope AND r.namespace = p.namespace \
                   AND r.tenant = CASE WHEN p.user_rate_scope = 'namespace' THEN '' ELSE p.tenant END \
                   AND r.provider = CASE WHEN p.user_rate_scope = 'provider' THEN p.provider ELSE '' END \
                   AND r.effective_user = q.effective_user \
                 WHERE q.namespace = $1 AND q.tenant = $2 AND q.provider = $3 AND q.effective_user = $4"
            ).bind(partition.namespace.as_str()).bind(partition.tenant.as_str())
                .bind(partition.provider.as_str()).bind(user.as_str()).fetch_optional(&self.pool).await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(row) = row else {
                return Ok(None);
            };
            let queue = queue_summary(&row, partition, user)?;
            let partition_mode = match row.try_get::<&str, _>("mode").map_err(invalid)? {
                "active" => PartitionMode::Active,
                "paused" => PartitionMode::Paused,
                "draining" => PartitionMode::Draining,
                _ => return Err(InspectionError::InconsistentState),
            };
            let user_rate_scope =
                match row.try_get::<&str, _>("user_rate_scope").map_err(invalid)? {
                    "provider" => UserRateScope::ProviderOnly,
                    "tenant" => UserRateScope::TenantGlobal,
                    "namespace" => UserRateScope::NamespaceGlobal,
                    _ => return Err(InspectionError::InconsistentState),
                };
            let observed_at = required_time(&row, "observed_at")?;
            let provider_next_slot_at = optional_time(&row, "provider_next_slot_at")?;
            let user_next_allowed_at = optional_time(&row, "user_next_allowed_at")?;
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
            let user_start_interval =
                interval(row.try_get("user_start_interval_us").map_err(invalid)?)?;
            let stored_user_start_interval = row
                .try_get::<Option<i64>, _>("stored_user_interval_us")
                .map_err(invalid)?
                .map(interval)
                .transpose()?;
            if row
                .try_get::<Option<i64>, _>("user_policy_version")
                .map_err(invalid)?
                .is_some_and(|value| value <= 0)
            {
                return Err(InspectionError::InconsistentState);
            }
            let mut blockers = Vec::new();
            if partition_mode != PartitionMode::Active {
                blockers.push(Block::PartitionInactive);
            }
            if queue.held {
                blockers.push(Block::QueueHeld);
            }
            if let Some(head) = &queue.head {
                config.validate_cost(head.cost).map_err(invalid)?;
                if head.state == StoredJobState::Leased {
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
            if stored_user_start_interval.is_some_and(|value| value != user_start_interval) {
                blockers.push(Block::UserRatePolicyMismatch);
            }
            Ok(Some(QueueDispatchSnapshot {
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
            }))
        })
    }
}
fn interval(value: i64) -> Result<Duration, InspectionError> {
    let value = u64::try_from(value).map_err(invalid)?;
    if value == 0 {
        return Err(InspectionError::InconsistentState);
    }
    Ok(Duration::from_micros(value))
}
