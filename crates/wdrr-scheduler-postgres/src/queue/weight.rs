//! Audited queue weight updates serialized with scheduling decisions.
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    PolicyControlError, PolicyControlFuture, QueueWeightCommand, QueueWeightOutcome,
    QueueWeightRepository, Weight,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresQueueWeightRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresQueueWeightRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed aborts of the original audited desired-state command.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }
    async fn set_inner(
        &self,
        command: &QueueWeightCommand,
    ) -> Result<QueueWeightOutcome, TransactionFailure<PolicyControlError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_locked(&mut tx, command).await;
        if matches!(&result, Ok(QueueWeightOutcome::Changed { .. })) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn set_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &QueueWeightCommand,
    ) -> Result<QueueWeightOutcome, TransactionFailure<PolicyControlError>> {
        let key = &command.partition;
        let row = sqlx::query("SELECT max_weight FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(row) = row else {
            return Ok(QueueWeightOutcome::NotFound);
        };
        let maximum = weight(row.try_get("max_weight").map_err(inconsistent)?)?;
        let queue = sqlx::query("SELECT weight FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(command.effective_user.as_str())
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(QueueWeightOutcome::NotFound);
        };
        let previous = weight(queue.try_get("weight").map_err(inconsistent)?)?;
        if command.weight.get() > maximum.get() {
            return Ok(QueueWeightOutcome::ExceedsMaximum { maximum });
        }
        if previous == command.weight {
            return Ok(QueueWeightOutcome::AlreadyInRequestedState);
        }
        // Preserve earned credit and the visit marker. Only a future unfunded
        // visit earns quantum under the new weight.
        let changed = sqlx::query("UPDATE scheduler_user_queues SET weight = $5 WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(command.effective_user.as_str()).bind(command.weight.get() as i32)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(PolicyControlError::InconsistentState.into());
        }
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, actor, action, reason, previous_queue_weight, corrected_queue_weight) VALUES ($1, $2, $3, $4, $5, 'queue-weight-changed', $6, $7, $8)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(command.effective_user.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(i64::from(previous.get())).bind(i64::from(command.weight.get()))
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(QueueWeightOutcome::Changed {
            previous,
            current: command.weight,
        })
    }
}
impl QueueWeightRepository for PostgresQueueWeightRepository {
    fn set_weight<'a>(
        &'a self,
        command: &'a QueueWeightCommand,
    ) -> PolicyControlFuture<'a, QueueWeightOutcome> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.set_inner(command),
                unavailable,
            )
            .await
        })
    }
}
fn weight(value: i32) -> Result<Weight, PolicyControlError> {
    Weight::new(u32::try_from(value).map_err(inconsistent)?).map_err(inconsistent)
}
fn unavailable(_: sqlx::Error) -> PolicyControlError {
    PolicyControlError::Unavailable
}
fn inconsistent(_: impl std::fmt::Debug) -> PolicyControlError {
    PolicyControlError::InconsistentState
}
