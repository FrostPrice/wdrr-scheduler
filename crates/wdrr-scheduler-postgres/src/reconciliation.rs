//! Bounded, read-only verification of one durable user FIFO.

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    EffectiveUserId, GlobalCapacityReconciliation, GlobalCapacityReconciliationFuture,
    GlobalCapacityReconciliationRepository, PartitionKey, PartitionReconciliation,
    PartitionReconciliationFuture, PartitionReconciliationRepository, QueueReconciliation,
    ReconciliationError, ReconciliationFuture, ReconciliationLimit, ReconciliationRepository,
};

impl GlobalCapacityReconciliationRepository for PostgresReconciliationRepository {
    fn check_global_capacity(
        &self,
        limit: ReconciliationLimit,
    ) -> GlobalCapacityReconciliationFuture<'_> {
        Box::pin(async move {
            // The singleton and bounded job sample share one statement snapshot.
            let row = sqlx::query(
                "SELECT c.pending_count, sampled.observed_pending FROM scheduler_capacity c \
                 CROSS JOIN LATERAL (SELECT count(*) AS observed_pending FROM ( \
                   SELECT job_id FROM scheduler_jobs \
                   WHERE state IN ('pending', 'leased', 'retry_wait') \
                   ORDER BY job_id LIMIT $1 \
                 ) active_jobs) sampled WHERE c.singleton = true",
            )
            .bind(i64::from(limit.get()) + 1)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| ReconciliationError::Unavailable)?;
            row.map(|row| {
                let stored: i64 = row.try_get("pending_count").map_err(inconsistent)?;
                let observed: i64 = row.try_get("observed_pending").map_err(inconsistent)?;
                if observed < 0 || observed > i64::from(limit.get()) + 1 {
                    return Err(ReconciliationError::InconsistentState);
                }
                Ok(GlobalCapacityReconciliation {
                    stored_pending: u64::try_from(stored).map_err(inconsistent)?,
                    observed_pending: u16::try_from(observed).map_err(inconsistent)?,
                    complete: observed <= i64::from(limit.get()),
                })
            })
            .transpose()
        })
    }
}

#[derive(Clone)]
pub struct PostgresReconciliationRepository {
    pool: PgPool,
}

impl PartitionReconciliationRepository for PostgresReconciliationRepository {
    fn check_partition<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: ReconciliationLimit,
    ) -> PartitionReconciliationFuture<'a> {
        Box::pin(async move {
            // The partition row and bounded active-job sample share one
            // statement snapshot. The active FIFO index covers the partition
            // prefix, so this never scans unrelated partitions.
            let row = sqlx::query(
                "SELECT p.pending_count, p.in_flight, p.unstarted, \
                 sampled.observed_pending, sampled.observed_in_flight, \
                 sampled.observed_unstarted FROM scheduler_partitions p \
                 CROSS JOIN LATERAL ( \
                   SELECT count(*) AS observed_pending, \
                     count(*) FILTER (WHERE state = 'leased') AS observed_in_flight, \
                     count(*) FILTER (WHERE state = 'leased' AND attempt_started_at IS NULL) \
                       AS observed_unstarted \
                   FROM ( \
                     SELECT state, attempt_started_at FROM scheduler_jobs j \
                     WHERE j.namespace = p.namespace AND j.tenant = p.tenant \
                       AND j.provider = p.provider \
                       AND j.state IN ('pending', 'leased', 'retry_wait') \
                     ORDER BY effective_user, user_sequence LIMIT $4 \
                   ) active_jobs \
                 ) sampled \
                 WHERE p.namespace = $1 AND p.tenant = $2 AND p.provider = $3",
            )
            .bind(partition.namespace.as_str())
            .bind(partition.tenant.as_str())
            .bind(partition.provider.as_str())
            .bind(i64::from(limit.get()) + 1)
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| ReconciliationError::Unavailable)?;
            row.map(|row| {
                let stored_pending: i64 = row.try_get("pending_count").map_err(inconsistent)?;
                let stored_in_flight: i32 = row.try_get("in_flight").map_err(inconsistent)?;
                let stored_unstarted: i32 = row.try_get("unstarted").map_err(inconsistent)?;
                let observed_pending: i64 =
                    row.try_get("observed_pending").map_err(inconsistent)?;
                let observed_in_flight: i64 =
                    row.try_get("observed_in_flight").map_err(inconsistent)?;
                let observed_unstarted: i64 =
                    row.try_get("observed_unstarted").map_err(inconsistent)?;
                if observed_pending < 0
                    || observed_pending > i64::from(limit.get()) + 1
                    || observed_in_flight < 0
                    || observed_in_flight > observed_pending
                    || observed_unstarted < 0
                    || observed_unstarted > observed_in_flight
                {
                    return Err(ReconciliationError::InconsistentState);
                }
                Ok(PartitionReconciliation {
                    stored_pending: u64::try_from(stored_pending).map_err(inconsistent)?,
                    stored_in_flight: u64::try_from(stored_in_flight).map_err(inconsistent)?,
                    stored_unstarted: u64::try_from(stored_unstarted).map_err(inconsistent)?,
                    observed_pending: u16::try_from(observed_pending).map_err(inconsistent)?,
                    observed_in_flight: u16::try_from(observed_in_flight).map_err(inconsistent)?,
                    observed_unstarted: u16::try_from(observed_unstarted).map_err(inconsistent)?,
                    complete: observed_pending <= i64::from(limit.get()),
                })
            })
            .transpose()
        })
    }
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
