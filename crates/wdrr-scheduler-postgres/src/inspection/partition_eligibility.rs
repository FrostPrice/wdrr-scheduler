use super::{
    PostgresInspectionRepository, invalid, queue_dispatch::decode_dispatch, required_time,
};
use sqlx::Row;
use wdrr_scheduler_core::*;
impl PartitionEligibilityInspectionRepository for PostgresInspectionRepository {
    fn partition_eligibility<'a>(
        &'a self,
        key: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionEligibility>> {
        Box::pin(async move {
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
            let observed_at = required_time(first, "observed_at")?;
            let populated = first
                .try_get::<Option<i64>, _>("ring_position")
                .map_err(invalid)?
                .is_some();
            let mut result = PartitionEligibility {
                observed_at,
                sampled_count: 0,
                complete: !populated || rows.len() <= usize::from(limit.get()),
                eligible_count: 0,
                blockers: Vec::new(),
                oldest_eligible_ready_at: None,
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
                    if snapshot.blockers.is_empty() {
                        let ready = snapshot
                            .queue
                            .head
                            .ok_or(InspectionError::InconsistentState)?
                            .ready_at;
                        result.eligible_count += 1;
                        result.oldest_eligible_ready_at = Some(
                            result
                                .oldest_eligible_ready_at
                                .map_or(ready, |old| old.min(ready)),
                        );
                    }
                    for blocker in snapshot.blockers {
                        if let Some(existing) =
                            result.blockers.iter_mut().find(|b| b.blocker == blocker)
                        {
                            existing.count += 1;
                        } else {
                            result
                                .blockers
                                .push(EligibilityBlockCount { blocker, count: 1 });
                        }
                    }
                }
            }
            Ok(Some(result))
        })
    }
}
