//! Durable partition coordinator lease and monotonic fence transitions.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    CoordinatorError, CoordinatorFuture, CoordinatorId, CoordinatorLease, CoordinatorRepository,
    PartitionKey, SchedulerFence,
};

#[derive(Clone)]
pub struct PostgresCoordinatorRepository {
    pool: PgPool,
}

impl PostgresCoordinatorRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    async fn transition(
        &self,
        partition: &PartitionKey,
        owner: &CoordinatorId,
        expected_fence: Option<SchedulerFence>,
        duration: Duration,
    ) -> Result<Option<CoordinatorLease>, CoordinatorError> {
        let micros =
            i64::try_from(duration.as_micros()).map_err(|_| CoordinatorError::InvalidDuration)?;
        if micros == 0 || !duration.subsec_nanos().is_multiple_of(1000) {
            return Err(CoordinatorError::InvalidDuration);
        }

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|_| CoordinatorError::Unavailable)?;
        let row = sqlx::query(
            "SELECT coordinator_owner, coordinator_expires_at, coordinator_fence \
             FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 FOR UPDATE",
        )
        .bind(partition.namespace.as_str())
        .bind(partition.tenant.as_str())
        .bind(partition.provider.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| CoordinatorError::Unavailable)?;
        let Some(row) = row else { return Ok(None) };

        // Read server time after the partition lock is held. A waiter must not
        // decide ownership using a timestamp sampled before its lock wait.
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| CoordinatorError::Unavailable)?;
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

        let next_fence = if let Some(expected) = expected_fence {
            if !live || !same_owner || current_fence != expected.get() as i64 {
                return Ok(None);
            }
            current_fence
        } else if live && !same_owner {
            return Ok(None);
        } else if live {
            current_fence
        } else {
            current_fence
                .checked_add(1)
                .ok_or(CoordinatorError::FenceExhausted)?
        };
        let fence =
            SchedulerFence::try_from(next_fence).map_err(|_| CoordinatorError::Unavailable)?;
        let expires_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE scheduler_partitions SET coordinator_owner = $4, \
             coordinator_fence = $5, coordinator_expires_at = \
             GREATEST(coordinator_expires_at, clock_timestamp() + \
               ($6::bigint / 1000000) * interval '1 second' + \
               ($6::bigint % 1000000) * interval '1 microsecond') \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND (NOT $7::boolean OR coordinator_expires_at > clock_timestamp()) \
             RETURNING coordinator_expires_at",
        )
        .bind(partition.namespace.as_str())
        .bind(partition.tenant.as_str())
        .bind(partition.provider.as_str())
        .bind(owner.as_str())
        .bind(next_fence)
        .bind(micros)
        .bind(live)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| CoordinatorError::Unavailable)?;
        let Some(expires_at) = expires_at else {
            return Ok(None);
        };
        tx.commit()
            .await
            .map_err(|_| CoordinatorError::Unavailable)?;
        Ok(Some(CoordinatorLease {
            fence,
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
