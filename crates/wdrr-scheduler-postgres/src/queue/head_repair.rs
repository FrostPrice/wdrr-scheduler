//! Audited repair of one FIFO head after bounded exact verification.

use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    HeadRepairCommand, HeadRepairError, HeadRepairFuture, HeadRepairOutcome, HeadRepairRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresHeadRepairRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresHeadRepairRepository {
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

    async fn repair_inner(
        &self,
        command: &HeadRepairCommand,
    ) -> Result<HeadRepairOutcome, TransactionFailure<HeadRepairError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::repair_locked(&mut tx, command).await;
        if matches!(&result, Ok(HeadRepairOutcome::Repaired { .. })) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn repair_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &HeadRepairCommand,
    ) -> Result<HeadRepairOutcome, TransactionFailure<HeadRepairError>> {
        let key = &command.partition;
        // All normal writers of the FIFO take the partition before the queue.
        // Holding both makes the bounded verification valid until commit.
        let partition = sqlx::query(
            "SELECT 1 FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if partition.is_none() {
            return Ok(HeadRepairOutcome::NotFound);
        }
        let queue = sqlx::query(
            "SELECT pending_count, head_sequence, next_sequence FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(HeadRepairOutcome::NotFound);
        };
        let stored_count: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
        let previous: Option<i64> = queue.try_get("head_sequence").map_err(inconsistent)?;
        let next_sequence: i64 = queue.try_get("next_sequence").map_err(inconsistent)?;
        let sampled = sqlx::query(
            "SELECT count(*) AS observed_count, min(user_sequence) AS observed_head, max(user_sequence) AS observed_tail \
             FROM (SELECT user_sequence FROM scheduler_jobs WHERE namespace = $1 \
               AND tenant = $2 AND provider = $3 AND effective_user = $4 \
               AND state IN ('pending', 'leased', 'retry_wait') \
               ORDER BY user_sequence LIMIT $5) active_jobs",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .bind(i64::from(command.limit.get()) + 1)
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let observed_count: i64 = sampled.try_get("observed_count").map_err(inconsistent)?;
        let corrected: Option<i64> = sampled.try_get("observed_head").map_err(inconsistent)?;
        let previous_u64 = previous.map(sequence).transpose()?;
        let corrected_u64 = corrected.map(sequence).transpose()?;
        let tail: Option<i64> = sampled.try_get("observed_tail").map_err(inconsistent)?;
        if tail.is_some_and(|value| value >= next_sequence) {
            return Err(HeadRepairError::InconsistentState.into());
        }
        if observed_count < 0 || observed_count > i64::from(command.limit.get()) + 1 {
            return Err(HeadRepairError::InconsistentState.into());
        }
        if observed_count > i64::from(command.limit.get()) {
            return Ok(HeadRepairOutcome::Incomplete);
        }
        if stored_count != observed_count {
            return Ok(HeadRepairOutcome::CountMismatch {
                stored: u64::try_from(stored_count).map_err(inconsistent)?,
                observed: u64::try_from(observed_count).map_err(inconsistent)?,
            });
        }
        if previous == corrected {
            return Ok(HeadRepairOutcome::AlreadyCorrect);
        }
        let previous_u64 = previous_u64.ok_or(HeadRepairError::InconsistentState)?;
        let corrected_u64 = corrected_u64.ok_or(HeadRepairError::InconsistentState)?;
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET head_sequence = $5, deficit = 0, \
             visit_funded = false WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND effective_user = $4 AND head_sequence IS NOT DISTINCT FROM $6",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .bind(corrected)
        .bind(previous)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(HeadRepairError::InconsistentState.into());
        }
        super::lease::mark_displaced_handoffs(
            tx,
            key,
            &command.effective_user,
            previous,
            corrected,
        )
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, actor, action, \
             reason, previous_head_sequence, corrected_head_sequence) \
             VALUES ($1, $2, $3, $4, $5, 'queue-head-repaired', $6, $7, $8)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .bind(command.actor.as_str())
        .bind(command.reason.as_str())
        .bind(previous)
        .bind(corrected)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        Ok(HeadRepairOutcome::Repaired {
            previous: previous_u64,
            corrected: corrected_u64,
        })
    }
}

impl HeadRepairRepository for PostgresHeadRepairRepository {
    fn repair_head<'a>(&'a self, command: &'a HeadRepairCommand) -> HeadRepairFuture<'a> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.repair_inner(command),
                unavailable,
            )
            .await
        })
    }
}

fn sequence(value: i64) -> Result<u64, HeadRepairError> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(HeadRepairError::InconsistentState)
}

fn unavailable(_: sqlx::Error) -> HeadRepairError {
    HeadRepairError::Unavailable
}

fn inconsistent(_: impl std::fmt::Debug) -> HeadRepairError {
    HeadRepairError::InconsistentState
}
