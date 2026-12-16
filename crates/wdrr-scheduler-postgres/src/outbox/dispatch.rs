//! Durable outbox claiming and acknowledgement around an application publisher.

use std::num::NonZeroU16;
use std::time::Duration;

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    DeliveryId, ErrorCode, EventType, JobId, OutboxEnvelope, OutboxPublisher, TransitionVersion,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

const MAX_LEASE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboxDispatchOutcome {
    /// No row is currently claimable; unpublished rows may still have live claims.
    Idle,
    Published {
        delivery_id: DeliveryId,
    },
    PublishFailed {
        delivery_id: DeliveryId,
        code: ErrorCode,
    },
    /// Transport accepted the event, but this claim could not acknowledge it.
    LeaseLost {
        delivery_id: DeliveryId,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxDispatchError {
    InvalidLease,
    CorruptRow,
    Unavailable,
}

impl std::fmt::Display for OutboxDispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidLease => f.write_str(
                "outbox claim lease must be whole microseconds, between 1 microsecond and 24 hours",
            ),
            Self::CorruptRow => f.write_str("invalid durable outbox row"),
            Self::Unavailable => f.write_str("outbox dispatch unavailable"),
        }
    }
}

impl std::error::Error for OutboxDispatchError {}

#[derive(Clone)]
pub struct PostgresOutboxDispatcher {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresOutboxDispatcher {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed claim/ack aborts independently; never repeat the publisher.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    /// Claims at most one pending row. The publisher runs after the claim
    /// transaction commits, and acknowledgement is a separate fenced write.
    /// Creation time orders new deliveries. An expired claim rejoins at its
    /// expiry time so a long retry delay cannot starve already waiting rows.
    pub async fn dispatch_one<P: OutboxPublisher + ?Sized>(
        &self,
        publisher: &P,
        lease: Duration,
    ) -> Result<OutboxDispatchOutcome, OutboxDispatchError> {
        let lease_us =
            i64::try_from(lease.as_micros()).map_err(|_| OutboxDispatchError::InvalidLease)?;
        if lease_us == 0 || lease > MAX_LEASE || !lease.subsec_nanos().is_multiple_of(1_000) {
            return Err(OutboxDispatchError::InvalidLease);
        }
        let row = self.claim_one(lease_us).await?;
        let Some(row) = row else {
            return Ok(OutboxDispatchOutcome::Idle);
        };
        let envelope = decode(&row)?;
        let generation: i64 = row
            .try_get("claim_generation")
            .map_err(|_| OutboxDispatchError::CorruptRow)?;
        let delivery_id = envelope.delivery_id.clone();
        if let Err(error) = publisher.publish(&envelope).await {
            // Keep the claim until expiry so repeated failures do not hot-loop
            // on the oldest row and block eligible events behind it.
            return Ok(OutboxDispatchOutcome::PublishFailed {
                delivery_id,
                code: error.code().clone(),
            });
        }
        if self.acknowledge(&delivery_id, generation).await? {
            Ok(OutboxDispatchOutcome::Published { delivery_id })
        } else {
            Ok(OutboxDispatchOutcome::LeaseLost { delivery_id })
        }
    }

    async fn claim_one(
        &self,
        lease_us: i64,
    ) -> Result<Option<sqlx::postgres::PgRow>, OutboxDispatchError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || async {
                let row = sqlx::query(
                    "WITH candidate AS (SELECT delivery_id FROM scheduler_outbox \
             WHERE published_at IS NULL AND claim_generation < 9223372036854775807 \
             AND COALESCE(claim_expires_at, created_at) <= statement_timestamp() \
             ORDER BY COALESCE(claim_expires_at, created_at), delivery_id FOR UPDATE SKIP LOCKED LIMIT 1) \
             UPDATE scheduler_outbox AS o SET claim_generation = o.claim_generation + 1, \
             claim_expires_at = clock_timestamp() + $1::bigint * interval '1 microsecond' \
             FROM candidate WHERE o.delivery_id = candidate.delivery_id \
             RETURNING o.delivery_id, o.job_id, o.transition_version, o.event_type, \
             o.payload_version, o.body, o.claim_generation",
                )
                .bind(lease_us)
                .fetch_optional(&self.pool)
                .await
                .map_err(TransactionFailure::Storage)?;
                Ok(row)
            },
            unavailable,
        )
        .await
    }

    async fn acknowledge(
        &self,
        delivery_id: &DeliveryId,
        generation: i64,
    ) -> Result<bool, OutboxDispatchError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || async {
                // A lock-only waiter can resume an UPDATE without re-evaluating
                // its WHERE clause. Take the lock before testing the live lease.
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(TransactionFailure::Storage)?;
                // Discard receipts already known to be stale without waiting
                // for a newer publisher or a retention transaction.
                let current = sqlx::query(
                    "SELECT 1 FROM scheduler_outbox WHERE delivery_id = $1 \
                     AND claim_generation = $2 AND published_at IS NULL \
                     AND claim_expires_at > clock_timestamp() FOR UPDATE",
                )
                .bind(delivery_id.as_str())
                .bind(generation)
                .fetch_optional(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?;
                if current.is_none() {
                    tx.rollback().await.map_err(TransactionFailure::Storage)?;
                    return Ok(false);
                }
                let result = sqlx::query(
                    "UPDATE scheduler_outbox SET published_at = clock_timestamp(), \
                     claim_expires_at = NULL WHERE delivery_id = $1 AND claim_generation = $2 \
                     AND published_at IS NULL AND claim_expires_at > clock_timestamp()",
                )
                .bind(delivery_id.as_str())
                .bind(generation)
                .execute(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?;
                tx.commit().await.map_err(TransactionFailure::Storage)?;
                Ok(result.rows_affected() == 1)
            },
            unavailable,
        )
        .await
    }
}

fn decode(row: &sqlx::postgres::PgRow) -> Result<OutboxEnvelope, OutboxDispatchError> {
    let version: i64 = row.try_get("transition_version").map_err(corrupt)?;
    let payload_version: i32 = row.try_get("payload_version").map_err(corrupt)?;
    Ok(OutboxEnvelope {
        delivery_id: DeliveryId::new(row.try_get::<String, _>("delivery_id").map_err(corrupt)?)
            .map_err(corrupt)?,
        job_id: JobId::new(row.try_get::<String, _>("job_id").map_err(corrupt)?)
            .map_err(corrupt)?,
        transition_version: TransitionVersion::new(u64::try_from(version).map_err(corrupt)?)
            .map_err(corrupt)?,
        event_type: EventType::new(row.try_get::<String, _>("event_type").map_err(corrupt)?)
            .map_err(corrupt)?,
        payload_version: NonZeroU16::new(u16::try_from(payload_version).map_err(corrupt)?)
            .ok_or(OutboxDispatchError::CorruptRow)?,
        body: row.try_get("body").map_err(corrupt)?,
    })
}

fn unavailable(_: sqlx::Error) -> OutboxDispatchError {
    OutboxDispatchError::Unavailable
}

fn corrupt<T>(_: T) -> OutboxDispatchError {
    OutboxDispatchError::CorruptRow
}
