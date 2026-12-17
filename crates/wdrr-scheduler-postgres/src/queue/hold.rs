//! Audited, idempotent hold and release of a user FIFO.

use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    QueueHoldCommand, QueueHoldError, QueueHoldFuture, QueueHoldOutcome, QueueHoldRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresQueueHoldRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresQueueHoldRepository {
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

    async fn set_held_inner(
        &self,
        command: &QueueHoldCommand,
        held: bool,
    ) -> Result<QueueHoldOutcome, TransactionFailure<QueueHoldError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_held_locked(&mut tx, command, held).await;
        match &result {
            Ok(QueueHoldOutcome::Changed) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                // A repeated command can be followed immediately by dispatch.
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn set_held_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &QueueHoldCommand,
        held: bool,
    ) -> Result<QueueHoldOutcome, TransactionFailure<QueueHoldError>> {
        let key = &command.partition;
        // Match the partition -> queue lock order used by ring and claim.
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
            return Ok(QueueHoldOutcome::NotFound);
        }
        let queue = sqlx::query(
            "SELECT held FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(QueueHoldOutcome::NotFound);
        };
        let current: bool = queue.try_get("held").map_err(unavailable)?;
        if current == held {
            return Ok(QueueHoldOutcome::AlreadyInRequestedState);
        }
        sqlx::query(
            "UPDATE scheduler_user_queues SET held = $5 WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .bind(held)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, actor, action, reason) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(command.effective_user.as_str())
        .bind(command.actor.as_str())
        .bind(if held { "queue-held" } else { "queue-released" })
        .bind(command.reason.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        Ok(QueueHoldOutcome::Changed)
    }
}

impl QueueHoldRepository for PostgresQueueHoldRepository {
    fn set_held<'a>(&'a self, command: &'a QueueHoldCommand, held: bool) -> QueueHoldFuture<'a> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.set_held_inner(command, held),
                unavailable,
            )
            .await
        })
    }
}

fn unavailable(_: sqlx::Error) -> QueueHoldError {
    QueueHoldError::Unavailable
}
