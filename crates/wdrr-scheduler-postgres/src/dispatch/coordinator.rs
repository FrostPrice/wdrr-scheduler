//! Durable partition coordinator lease and monotonic fence transitions.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    CoordinatorError, CoordinatorFuture, CoordinatorId, CoordinatorLease, CoordinatorRepository,
    PartitionKey, SchedulerFence,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresCoordinatorRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresCoordinatorRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only known transaction aborts, rechecking ownership and fence.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn transition(
        &self,
        partition: &PartitionKey,
        owner: &CoordinatorId,
        expected_fence: Option<SchedulerFence>,
        duration: Duration,
    ) -> Result<Option<CoordinatorLease>, CoordinatorError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.transition_inner(partition, owner, expected_fence, duration),
            |_| CoordinatorError::Unavailable,
        )
        .await
    }

    async fn transition_inner(
        &self,
        partition: &PartitionKey,
        owner: &CoordinatorId,
        expected_fence: Option<SchedulerFence>,
        duration: Duration,
    ) -> Result<Option<CoordinatorLease>, TransactionFailure<CoordinatorError>> {
        let micros = CoordinatorLease::duration_micros(duration)?;

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result =
            Self::transition_locked(&mut tx, partition, owner, expected_fence, micros).await;
        if matches!(result, Ok(Some(_))) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            // Preparation and claim may immediately try this row with SKIP LOCKED.
            tx.rollback()
                .await
                .map_err(|_| CoordinatorError::Unavailable)?;
        }
        result
    }

    async fn transition_locked(
        tx: &mut Transaction<'_, Postgres>,
        partition: &PartitionKey,
        owner: &CoordinatorId,
        expected_fence: Option<SchedulerFence>,
        micros: i64,
    ) -> Result<Option<CoordinatorLease>, TransactionFailure<CoordinatorError>> {
        let row = sqlx::query(
            "SELECT coordinator_owner, coordinator_expires_at, coordinator_fence \
             FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 FOR UPDATE",
        )
        .bind(partition.namespace.as_str())
        .bind(partition.tenant.as_str())
        .bind(partition.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(row) = row else { return Ok(None) };

        // Read server time after the partition lock is held. A waiter must not
        // decide ownership using a timestamp sampled before its lock wait.
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let requested_expiry = crate::timestamp::checked_add_micros(now, micros)
            .ok_or(CoordinatorError::InvalidDuration)?;
        let current_owner: Option<String> = row
            .try_get("coordinator_owner")
            .map_err(|_| CoordinatorError::Unavailable)?;
        let current_expiry: Option<DateTime<Utc>> = row
            .try_get("coordinator_expires_at")
            .map_err(|_| CoordinatorError::Unavailable)?;
        let current_fence: i64 = row
            .try_get("coordinator_fence")
            .map_err(|_| CoordinatorError::Unavailable)?;
        let live = current_expiry.is_some_and(|expiry| expiry > now);
        let same_owner = current_owner.as_deref() == Some(owner.as_str());

        if let Some(expected) = expected_fence {
            if !live || !same_owner || current_fence != expected.get() as i64 {
                return Ok(None);
            }
        } else if live && !same_owner {
            return Ok(None);
        }

        let advance = || {
            current_fence
                .checked_add(1)
                .ok_or(CoordinatorError::FenceExhausted)
        };
        let mut generation = if live { current_fence } else { advance()? };
        let expires_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE scheduler_partitions SET coordinator_owner = $4, \
             coordinator_fence = $5, coordinator_expires_at = \
             GREATEST(coordinator_expires_at, $6) \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND GREATEST(coordinator_expires_at, $6) > clock_timestamp() \
             AND ($7 OR coordinator_expires_at IS NULL OR coordinator_expires_at <= clock_timestamp()) \
             RETURNING coordinator_expires_at",
        )
        .bind(partition.namespace.as_str())
        .bind(partition.tenant.as_str())
        .bind(partition.provider.as_str())
        .bind(owner.as_str())
        .bind(generation)
        .bind(requested_expiry)
        .bind(live)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(expires_at) = expires_at else {
            return Ok(None);
        };
        // A write can stall after its predicate was evaluated. Only an
        // acquisition can cross the old deadline, with a new generation.
        let mut after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if live && current_expiry.is_some_and(|expiry| expiry <= after) {
            if expected_fence.is_some() || expires_at <= after {
                return Ok(None);
            }
            generation = advance()?;
            let updated = sqlx::query(
                "UPDATE scheduler_partitions SET coordinator_fence = $4 \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3",
            )
            .bind(partition.namespace.as_str())
            .bind(partition.tenant.as_str())
            .bind(partition.provider.as_str())
            .bind(generation)
            .execute(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            if updated.rows_affected() != 1 {
                return Ok(None);
            }
            after = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut **tx)
                .await
                .map_err(TransactionFailure::Storage)?;
        }
        if expires_at <= after {
            return Ok(None);
        }
        Ok(Some(CoordinatorLease {
            fence: SchedulerFence::try_from(generation)
                .map_err(|_| CoordinatorError::Unavailable)?,
            expires_at: expires_at.into(),
        }))
    }
}

impl CoordinatorRepository for PostgresCoordinatorRepository {
    fn acquire<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        duration: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(self.transition(partition, owner, None, duration))
    }

    fn renew<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        duration: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(self.transition(partition, owner, Some(fence), duration))
    }
}
