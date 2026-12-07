use super::{
    PostgresInspectionRepository, invalid, queue_dispatch::decode_dispatch, required_time,
};
use sqlx::Row;
use wdrr_scheduler_core::*;

impl PartitionWakeInspectionRepository for PostgresInspectionRepository {
    fn partition_wake_hint<'a>(
        &'a self,
        key: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
        Box::pin(async move {
            // Same bounded membership, head/rate joins and statement snapshot as
            // eligibility diagnostics. The lookahead is never decoded.
            let rows = sqlx::query(include_str!("sql/partition_eligibility.sql"))
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .bind(i64::from(limit.get()) + 1)
                .fetch_all(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let populated = first
                .try_get::<Option<i64>, _>("ring_position")
                .map_err(invalid)?
                .is_some();
            let mut result = PartitionWakeHint {
                observed_at: required_time(first, "observed_at")?,
                sampled_count: 0,
                complete: !populated || rows.len() <= usize::from(limit.get()),
                next_timed_opportunity_at: None,
            };
            if populated {
                for row in rows.iter().take(usize::from(limit.get())) {
                    let user = EffectiveUserId::new(
                        row.try_get::<String, _>("effective_user")
                            .map_err(invalid)?,
                    )
                    .map_err(invalid)?;
                    let snapshot = decode_dispatch(row, key, &user)?;
                    result.sampled_count += 1;
                    if !result.complete
                        || snapshot.blockers.iter().any(|blocker| {
                            !matches!(
                                blocker,
                                QueueDispatchBlock::NotYetAvailable
                                    | QueueDispatchBlock::ProviderRate
                                    | QueueDispatchBlock::UserRate
                            )
                        })
                    {
                        continue;
                    }
                    let head = snapshot
                        .queue
                        .head
                        .ok_or(InspectionError::InconsistentState)?;
                    let opportunity = [
                        Some(result.observed_at),
                        Some(head.ready_at),
                        snapshot.provider_next_slot_at,
                        snapshot.user_next_allowed_at,
                    ]
                    .into_iter()
                    .flatten()
                    .max()
                    .ok_or(InspectionError::InconsistentState)?;
                    if opportunity < head.expires_at {
                        result.next_timed_opportunity_at = Some(
                            result
                                .next_timed_opportunity_at
                                .map_or(opportunity, |old| old.min(opportunity)),
                        );
                    }
                }
            }
            Ok(Some(result))
        })
    }
}
