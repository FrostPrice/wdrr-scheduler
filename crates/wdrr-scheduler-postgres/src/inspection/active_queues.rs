use super::{PostgresInspectionRepository, invalid, queue_summary, required_time};
use sqlx::Row;
use wdrr_scheduler_core::{
    ActiveQueueInspectionRepository, ActiveQueuePage, ActiveQueueSnapshot, DisplayAlias,
    EffectiveUserId, InspectionError, InspectionFuture, PartitionKey,
};

impl ActiveQueueInspectionRepository for PostgresInspectionRepository {
    fn active_queues<'a>(
        &'a self,
        key: &'a PartitionKey,
        page: &'a ActiveQueuePage,
    ) -> InspectionFuture<'a, Option<ActiveQueueSnapshot>> {
        Box::pin(async move {
            let rows = sqlx::query(include_str!("sql/active_queues.sql"))
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .bind(page.after_ring_position().unwrap_or(0) as i64)
                .bind(i64::from(page.limit()) + 1)
                .bind(page.user_match().map(DisplayAlias::as_str))
                .fetch_all(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let observed_at = required_time(first, "observed_at")?;
            // An existing empty partition contributes one null queue row.
            let populated = first
                .try_get::<Option<i64>, _>("ring_position")
                .map_err(invalid)?
                .is_some();
            let more = populated && rows.len() > usize::from(page.limit());
            let mut queues = Vec::new();
            if populated {
                for row in rows.iter().take(usize::from(page.limit())) {
                    let user = EffectiveUserId::new(
                        row.try_get::<String, _>("effective_user")
                            .map_err(invalid)?,
                    )
                    .map_err(invalid)?;
                    queues.push(queue_summary(row, key, &user)?);
                }
            }
            let next_after_ring_position = if more {
                queues.last().map(|q| q.ring_position)
            } else {
                None
            };
            Ok(Some(ActiveQueueSnapshot {
                observed_at,
                queues,
                next_after_ring_position,
            }))
        })
    }
}
