use super::{
    PostgresInspectionRepository, invalid, optional_time, partition_summary, positive_u64,
    required_time,
};
use sqlx::Row;
use std::time::Duration;
use wdrr_scheduler_core::{
    CoordinatorId, CoordinatorStatus, InspectionError, InspectionFuture,
    PartitionDispatchBlock as Block, PartitionHealth, PartitionHealthInspectionRepository,
    PartitionKey, PartitionMode,
};

impl PartitionHealthInspectionRepository for PostgresInspectionRepository {
    fn partition_health<'a>(
        &'a self,
        key: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>> {
        Box::pin(async move {
            let row = sqlx::query(include_str!("sql/partition_health.sql"))
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(row) = row else {
                return Ok(None);
            };
            let partition = partition_summary(&row)?;
            if partition.max_pending == 0
                || partition.max_user_pending == 0
                || partition.max_in_flight == 0
                || partition.max_unstarted == 0
                || partition.max_unstarted > partition.max_in_flight
                || partition.unstarted > partition.max_unstarted
                || partition.unstarted > partition.in_flight
            {
                return Err(InspectionError::InconsistentState);
            }
            let observed_at = required_time(&row, "observed_at")?;
            let coordinator_owner = row
                .try_get::<Option<String>, _>("coordinator_owner")
                .map_err(invalid)?
                .map(CoordinatorId::new)
                .transpose()
                .map_err(invalid)?;
            let coordinator_status = match (&coordinator_owner, partition.coordinator_expires_at) {
                (None, None) => CoordinatorStatus::Unowned,
                (Some(_), Some(expiry)) if partition.coordinator_fence.is_some() => {
                    if expiry > observed_at {
                        CoordinatorStatus::Live
                    } else {
                        CoordinatorStatus::Expired
                    }
                }
                _ => return Err(InspectionError::InconsistentState),
            };
            let positive = |name| -> Result<u64, InspectionError> {
                let value = positive_u64(row.try_get(name).map_err(invalid)?)?;
                if value == 0 {
                    return Err(InspectionError::InconsistentState);
                }
                Ok(value)
            };
            let provider_start_interval =
                Duration::from_micros(positive("provider_start_interval_us")?);
            let provider_next_slot_at = optional_time(&row, "provider_next_slot_at")?;
            let mut dispatch_blockers = Vec::new();
            if partition.mode == PartitionMode::Paused {
                dispatch_blockers.push(Block::Paused);
            }
            if partition.pending_count == 0 {
                dispatch_blockers.push(Block::NoPendingWork);
            }
            if partition.in_flight >= partition.max_in_flight {
                dispatch_blockers.push(Block::ProviderConcurrency);
            }
            if partition.unstarted >= partition.max_unstarted {
                dispatch_blockers.push(Block::UnstartedCapacity);
            }
            if provider_next_slot_at.is_some_and(|slot| slot > observed_at) {
                dispatch_blockers.push(Block::ProviderRate);
            }
            Ok(Some(PartitionHealth {
                partition,
                observed_at,
                coordinator_owner,
                coordinator_status,
                provider_start_interval,
                provider_next_slot_at,
                provider_rate_version: positive("provider_rate_version")?,
                provider_concurrency_version: positive("provider_concurrency_version")?,
                unstarted_capacity_version: positive("unstarted_capacity_version")?,
                dispatch_blockers,
            }))
        })
    }
}
