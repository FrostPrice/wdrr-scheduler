//! Audited counter correction after bounded verification under normal writer locks.

use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{
    CounterRepairError, CounterRepairFuture, CounterRepairOutcome, GlobalCapacityRepairCommand,
    GlobalCapacityRepairRepository, PartitionCounterRepairCommand,
    PartitionCounterRepairRepository, PartitionCounterValues,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresCounterRepairRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresCounterRepairRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed repair aborts with a fresh recount and the original budget.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn repair_partition_inner(
        &self,
        command: &PartitionCounterRepairCommand,
    ) -> Result<CounterRepairOutcome<PartitionCounterValues>, TransactionFailure<CounterRepairError>>
    {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::repair_partition_locked(&mut tx, command).await;
        if matches!(&result, Ok(CounterRepairOutcome::Repaired { .. })) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn repair_partition_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &PartitionCounterRepairCommand,
    ) -> Result<CounterRepairOutcome<PartitionCounterValues>, TransactionFailure<CounterRepairError>>
    {
        let key = &command.partition;
        // Every normal writer of these counters locks the partition first.
        // Take the lock before the sample so verification remains exact until commit.
        let stored = sqlx::query(
            "SELECT pending_count AS pending, in_flight::bigint AS in_flight, \
             unstarted::bigint AS unstarted, max_pending, max_in_flight, max_unstarted \
             FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(stored) = stored else {
            return Ok(CounterRepairOutcome::NotFound);
        };
        let previous = partition_values(&stored)?;
        let max_pending: i64 = stored.try_get("max_pending").map_err(inconsistent)?;
        let max_in_flight: i32 = stored.try_get("max_in_flight").map_err(inconsistent)?;
        let max_unstarted: i32 = stored.try_get("max_unstarted").map_err(inconsistent)?;
        if max_pending <= 0 || max_in_flight <= 0 || max_unstarted <= 0 {
            return Err(CounterRepairError::InconsistentState.into());
        }
        let sampled = sqlx::query(
            "SELECT count(*) AS pending, \
               count(*) FILTER (WHERE state = 'leased') AS in_flight, \
               count(*) FILTER (WHERE state = 'leased' AND attempt_started_at IS NULL) \
                 AS unstarted \
             FROM (SELECT state, attempt_started_at FROM scheduler_jobs \
               WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
                 AND state IN ('pending', 'leased', 'retry_wait') \
               ORDER BY effective_user, user_sequence LIMIT $4) active_jobs",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(i64::from(command.limit.get()) + 1)
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let corrected = partition_values(&sampled)?;
        if corrected.pending > u64::from(command.limit.get()) + 1
            || u64::from(corrected.in_flight) > corrected.pending
            || corrected.unstarted > corrected.in_flight
        {
            return Err(CounterRepairError::InconsistentState.into());
        }
        if corrected.pending > u64::from(command.limit.get()) {
            return Ok(CounterRepairOutcome::Incomplete);
        }
        if corrected.pending > max_pending as u64
            || corrected.in_flight > max_in_flight as u32
            || corrected.unstarted > max_unstarted as u32
        {
            return Ok(CounterRepairOutcome::ExceedsLimits);
        }
        if previous == corrected {
            return Ok(CounterRepairOutcome::AlreadyCorrect);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = $4, in_flight = $5, \
             unstarted = $6 WHERE namespace = $1 AND tenant = $2 AND provider = $3",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(corrected.pending as i64)
        .bind(corrected.in_flight as i32)
        .bind(corrected.unstarted as i32)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CounterRepairError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, \
             previous_pending_count, corrected_pending_count, previous_in_flight, \
             corrected_in_flight, previous_unstarted, corrected_unstarted) \
             VALUES ($1, $2, $3, $4, 'partition-counters-repaired', $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.actor.as_str())
        .bind(command.reason.as_str())
        .bind(previous.pending as i64)
        .bind(corrected.pending as i64)
        .bind(i64::from(previous.in_flight))
        .bind(i64::from(corrected.in_flight))
        .bind(i64::from(previous.unstarted))
        .bind(i64::from(corrected.unstarted))
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        Ok(CounterRepairOutcome::Repaired {
            previous,
            corrected,
        })
    }

    async fn repair_global_inner(
        &self,
        command: &GlobalCapacityRepairCommand,
    ) -> Result<CounterRepairOutcome<u64>, TransactionFailure<CounterRepairError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::repair_global_locked(&mut tx, command).await;
        if matches!(&result, Ok(CounterRepairOutcome::Repaired { .. })) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn repair_global_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &GlobalCapacityRepairCommand,
    ) -> Result<CounterRepairOutcome<u64>, TransactionFailure<CounterRepairError>> {
        // All normal active-pending membership changes take the global lock.
        // Claims and retries may proceed: they do not change this membership.
        let stored = sqlx::query(
            "SELECT pending_count, max_pending FROM scheduler_capacity \
             WHERE singleton = true FOR UPDATE",
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(stored) = stored else {
            return Ok(CounterRepairOutcome::NotFound);
        };
        let previous: i64 = stored.try_get("pending_count").map_err(inconsistent)?;
        let previous = u64::try_from(previous).map_err(inconsistent)?;
        let max_pending: i64 = stored.try_get("max_pending").map_err(inconsistent)?;
        if max_pending <= 0 {
            return Err(CounterRepairError::InconsistentState.into());
        }
        let corrected: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (SELECT job_id FROM scheduler_jobs \
             WHERE state IN ('pending', 'leased', 'retry_wait') \
             ORDER BY job_id LIMIT $1) active_jobs",
        )
        .bind(i64::from(command.limit.get()) + 1)
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let corrected = u64::try_from(corrected).map_err(inconsistent)?;
        if corrected > u64::from(command.limit.get()) + 1 {
            return Err(CounterRepairError::InconsistentState.into());
        }
        if corrected > u64::from(command.limit.get()) {
            return Ok(CounterRepairOutcome::Incomplete);
        }
        if corrected > max_pending as u64 {
            return Ok(CounterRepairOutcome::ExceedsLimits);
        }
        if previous == corrected {
            return Ok(CounterRepairOutcome::AlreadyCorrect);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = $1, updated_at = clock_timestamp() \
             WHERE singleton = true",
        )
        .bind(corrected as i64)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CounterRepairError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_audit (scope, actor, action, reason, previous_pending_count, \
             corrected_pending_count) VALUES ('global', $1, 'global-capacity-repaired', $2, $3, $4)",
        )
        .bind(command.actor.as_str())
        .bind(command.reason.as_str())
        .bind(previous as i64)
        .bind(corrected as i64)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        Ok(CounterRepairOutcome::Repaired {
            previous,
            corrected,
        })
    }
}

impl PartitionCounterRepairRepository for PostgresCounterRepairRepository {
    fn repair_partition_counters<'a>(
        &'a self,
        command: &'a PartitionCounterRepairCommand,
    ) -> CounterRepairFuture<'a, PartitionCounterValues> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.repair_partition_inner(command),
                unavailable,
            )
            .await
        })
    }
}

impl GlobalCapacityRepairRepository for PostgresCounterRepairRepository {
    fn repair_global_capacity<'a>(
        &'a self,
        command: &'a GlobalCapacityRepairCommand,
    ) -> CounterRepairFuture<'a, u64> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.repair_global_inner(command),
                unavailable,
            )
            .await
        })
    }
}

fn partition_values(row: &PgRow) -> Result<PartitionCounterValues, CounterRepairError> {
    let pending: i64 = row.try_get("pending").map_err(inconsistent)?;
    let in_flight: i64 = row.try_get("in_flight").map_err(inconsistent)?;
    let unstarted: i64 = row.try_get("unstarted").map_err(inconsistent)?;
    Ok(PartitionCounterValues {
        pending: u64::try_from(pending).map_err(inconsistent)?,
        in_flight: u32::try_from(in_flight).map_err(inconsistent)?,
        unstarted: u32::try_from(unstarted).map_err(inconsistent)?,
    })
}

fn unavailable(_: sqlx::Error) -> CounterRepairError {
    CounterRepairError::Unavailable
}

fn inconsistent(_: impl std::fmt::Debug) -> CounterRepairError {
    CounterRepairError::InconsistentState
}
