//! Audited partition pause/resume and drain under the normal writer lock.
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    PartitionDrainCommand, PartitionDrainOutcome, PartitionDrainRepository, PartitionPauseCommand,
    PartitionPauseOutcome, PartitionPauseRepository, PolicyControlError, PolicyControlFuture,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresPartitionPauseRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresPartitionPauseRepository {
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
        command: &PartitionPauseCommand,
    ) -> Result<PartitionPauseOutcome, TransactionFailure<PolicyControlError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_locked(&mut tx, command).await;
        if matches!(&result, Ok(PartitionPauseOutcome::Changed)) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn set_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &PartitionPauseCommand,
    ) -> Result<PartitionPauseOutcome, TransactionFailure<PolicyControlError>> {
        let key = &command.partition;
        let row = sqlx::query("SELECT mode FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(row) = row else {
            return Ok(PartitionPauseOutcome::NotFound);
        };
        let previous: &str = row
            .try_get("mode")
            .map_err(|_| PolicyControlError::InconsistentState)?;
        if previous == "draining" {
            return Ok(PartitionPauseOutcome::Draining);
        }
        if !matches!(previous, "active" | "paused") {
            return Err(PolicyControlError::InconsistentState.into());
        }
        let current = if command.paused { "paused" } else { "active" };
        if previous == current {
            return Ok(PartitionPauseOutcome::AlreadyInRequestedState);
        }
        let changed = sqlx::query("UPDATE scheduler_partitions SET mode = $4 WHERE namespace = $1 AND tenant = $2 AND provider = $3")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(current)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(PolicyControlError::InconsistentState.into());
        }
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_partition_mode, corrected_partition_mode) VALUES ($1, $2, $3, $4, 'partition-pause-changed', $5, $6, $7)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(previous).bind(current)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(PartitionPauseOutcome::Changed)
    }
}
impl PartitionPauseRepository for PostgresPartitionPauseRepository {
    fn set_paused<'a>(
        &'a self,
        command: &'a PartitionPauseCommand,
    ) -> PolicyControlFuture<'a, PartitionPauseOutcome> {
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
fn unavailable(_: sqlx::Error) -> PolicyControlError {
    PolicyControlError::Unavailable
}

impl PostgresPartitionPauseRepository {
    async fn drain_inner(
        &self,
        command: &PartitionDrainCommand,
    ) -> Result<PartitionDrainOutcome, TransactionFailure<PolicyControlError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::drain_locked(&mut tx, command).await;
        if matches!(&result, Ok(PartitionDrainOutcome::Changed)) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn drain_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &PartitionDrainCommand,
    ) -> Result<PartitionDrainOutcome, TransactionFailure<PolicyControlError>> {
        let key = &command.partition;
        let previous: Option<String> = sqlx::query_scalar("SELECT mode FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(previous) = previous else {
            return Ok(PartitionDrainOutcome::NotFound);
        };
        if !matches!(previous.as_str(), "active" | "paused" | "draining") {
            return Err(PolicyControlError::InconsistentState.into());
        }
        if previous == "paused" && !command.draining {
            return Ok(PartitionDrainOutcome::Paused);
        }
        let current = if command.draining {
            "draining"
        } else {
            "active"
        };
        if previous == current {
            return Ok(PartitionDrainOutcome::AlreadyInRequestedState);
        }
        sqlx::query("UPDATE scheduler_partitions SET mode = $4 WHERE namespace = $1 AND tenant = $2 AND provider = $3")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str()).bind(current)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_drain_mode, corrected_drain_mode) VALUES ($1, $2, $3, $4, 'partition-drain-changed', $5, $6, $7)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(previous).bind(current)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(PartitionDrainOutcome::Changed)
    }
}
impl PartitionDrainRepository for PostgresPartitionPauseRepository {
    fn set_draining<'a>(
        &'a self,
        command: &'a PartitionDrainCommand,
    ) -> PolicyControlFuture<'a, PartitionDrainOutcome> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.drain_inner(command),
                unavailable,
            )
            .await
        })
    }
}
