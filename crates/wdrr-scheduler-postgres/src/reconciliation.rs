//! Bounded, read-only verification of one durable user FIFO.

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    EffectiveUserId, PartitionKey, QueueReconciliation, ReconciliationError, ReconciliationFuture,
    ReconciliationLimit, ReconciliationRepository,
};

#[derive(Clone)]
pub struct PostgresReconciliationRepository {
    pool: PgPool,
}

impl PostgresReconciliationRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl ReconciliationRepository for PostgresReconciliationRepository {
    fn check_queue<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
        limit: ReconciliationLimit,
    ) -> ReconciliationFuture<'a> {
        Box::pin(async move {
            // One statement gives the queue row and sampled jobs the same
            // PostgreSQL snapshot. The limit plus one distinguishes an exact
            // count from an incomplete scan without reading the whole FIFO.
            let row = sqlx::query(
                "SELECT q.pending_count, q.head_sequence, sampled.observed_count, \
                 sampled.observed_head FROM scheduler_user_queues q \
                 CROSS JOIN LATERAL ( \
                   SELECT count(*) AS observed_count, min(user_sequence) AS observed_head \
                   FROM ( \
                     SELECT user_sequence FROM scheduler_jobs j \
                     WHERE j.namespace = q.namespace AND j.tenant = q.tenant \
                       AND j.provider = q.provider AND j.effective_user = q.effective_user \
                       AND j.state IN ('pending', 'leased', 'retry_wait') \
                     ORDER BY user_sequence LIMIT $5 \
                   ) active_jobs \
                 ) sampled \
                 WHERE q.namespace = $1 AND q.tenant = $2 AND q.provider = $3 \
                   AND q.effective_user = $4",
            )
            .bind(partition.namespace.as_str())
            .bind(partition.tenant.as_str())
            .bind(partition.provider.as_str())
            .bind(user.as_str())
            .bind(i64::from(limit.get()) + 1)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| ReconciliationError::Unavailable)?;
            row.map(|row| {
                let stored: i64 = row.try_get("pending_count").map_err(inconsistent)?;
                let stored_head: Option<i64> =
                    row.try_get("head_sequence").map_err(inconsistent)?;
                let observed: i64 = row.try_get("observed_count").map_err(inconsistent)?;
                let observed_head: Option<i64> =
                    row.try_get("observed_head").map_err(inconsistent)?;
                if observed < 0 || observed > i64::from(limit.get()) + 1 {
                    return Err(ReconciliationError::InconsistentState);
                }
                Ok(QueueReconciliation {
                    stored_pending: u64::try_from(stored).map_err(inconsistent)?,
                    stored_head_sequence: stored_head.map(sequence).transpose()?,
                    observed_pending: u16::try_from(observed).map_err(inconsistent)?,
                    observed_head_sequence: observed_head.map(sequence).transpose()?,
                    complete: observed <= i64::from(limit.get()),
                })
            })
            .transpose()
        })
    }
}

fn sequence(value: i64) -> Result<u64, ReconciliationError> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(ReconciliationError::InconsistentState)
}

fn inconsistent(_: impl std::fmt::Debug) -> ReconciliationError {
    ReconciliationError::InconsistentState
}
