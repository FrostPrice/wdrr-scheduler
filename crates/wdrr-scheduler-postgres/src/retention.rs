//! Bounded content maintenance, independent of scheduling membership.
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    RetentionBatch, RetentionClass, RetentionCommand, RetentionCursor, RetentionError,
    RetentionFuture, RetentionRecordId, RetentionRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresRetentionRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresRetentionRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed aborts of the complete atomic bounded pass.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }
}
impl RetentionRepository for PostgresRetentionRepository {
    fn scrub<'a>(&'a self, command: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.scrub_inner(command),
                unavailable,
            )
            .await
        })
    }
}
fn unavailable(_: sqlx::Error) -> RetentionError {
    RetentionError::Unavailable
}

impl PostgresRetentionRepository {
    async fn scrub_inner(
        &self,
        command: &RetentionCommand,
    ) -> Result<RetentionBatch, TransactionFailure<RetentionError>> {
        let window_us = command.window.duration().as_micros() as i64;
        let after = command
            .after
            .as_ref()
            .map(|cursor| cursor_time(cursor.since, 0).map(|time| (time, cursor.id.as_str())))
            .transpose()?;
        let started = command
            .after
            .as_ref()
            .map(|cursor| cursor_time(cursor.sweep_started_at, window_us))
            .transpose()?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        // Filter age and keyset in the partial-index prefix. Do not filter
        // blockers here: that could scan arbitrarily many unpublished/locked rows.
        let select = match command.class {
            RetentionClass::TerminalJobPayload => include_str!("retention/sql/job_candidates.sql"),
            RetentionClass::PublishedOutboxBody => {
                include_str!("retention/sql/outbox_candidates.sql")
            }
        };
        // A cursor may narrow discovery, never make a young record eligible.
        // The post-lock updates still enforce the window using current DB time.
        let sweep_started_at = started.unwrap_or(now).min(now);
        let candidates = sqlx::query(select)
            .bind(sweep_started_at)
            .bind(window_us)
            .bind(after.map(|(time, _)| time))
            .bind(after.map(|(_, id)| id))
            .bind(i64::from(command.limit.get()))
            .fetch_all(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let mut batch = RetentionBatch {
            examined: candidates.len() as u16,
            scrubbed: 0,
            skipped: 0,
            removed_bytes: 0,
            next: None,
        };
        if candidates.len() == usize::from(command.limit.get()) {
            let last = candidates.last().expect("positive limit");
            batch.next = Some(RetentionCursor {
                sweep_started_at: sweep_started_at.into(),
                since: last
                    .try_get::<DateTime<Utc>, _>("since")
                    .map_err(|_| RetentionError::CorruptRow)?
                    .into(),
                id: RetentionRecordId::new(
                    last.try_get::<String, _>("id")
                        .map_err(|_| RetentionError::CorruptRow)?,
                )
                .map_err(|_| RetentionError::CorruptRow)?,
            });
        }
        for candidate in candidates {
            let id: String = candidate
                .try_get("id")
                .map_err(|_| RetentionError::CorruptRow)?;
            let since: DateTime<Utc> = candidate
                .try_get("since")
                .map_err(|_| RetentionError::CorruptRow)?;
            let lock = match command.class {
                RetentionClass::TerminalJobPayload => {
                    "SELECT job_id FROM scheduler_jobs WHERE job_id=$1 AND terminal_at=$2 \
                     AND state IN ('succeeded','failed','expired','cancelled') \
                     AND lease_token IS NULL AND payload_scrubbed_at IS NULL FOR UPDATE SKIP LOCKED"
                }
                RetentionClass::PublishedOutboxBody => {
                    "SELECT delivery_id FROM scheduler_outbox WHERE delivery_id=$1 AND published_at=$2 \
                     AND body_scrubbed_at IS NULL \
                     AND (claim_expires_at IS NULL OR claim_expires_at <= clock_timestamp()) \
                     FOR UPDATE SKIP LOCKED"
                }
            };
            if sqlx::query(lock)
                .bind(&id)
                .bind(since)
                .fetch_optional(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?
                .is_none()
            {
                batch.skipped += 1;
                continue;
            }
            // A separate statement after the lock observes commits that won a
            // race with candidate discovery (not an earlier statement snapshot).
            let update = match command.class {
                RetentionClass::TerminalJobPayload => {
                    "WITH old AS (SELECT job_id,namespace,tenant,provider,effective_user, \
                     COALESCE(octet_length(payload_bytes),octet_length(payload_reference))::bigint AS removed \
                     FROM scheduler_jobs WHERE job_id=$1 \
                     AND state IN ('succeeded','failed','expired','cancelled') AND lease_token IS NULL \
                     AND payload_scrubbed_at IS NULL \
                     AND terminal_at <= $2 - $3::bigint * interval '1 microsecond' \
                     AND NOT EXISTS (SELECT 1 FROM scheduler_outbox WHERE job_id=$1 AND published_at IS NULL)) \
                     UPDATE scheduler_jobs j SET payload_digest=sha256(COALESCE(j.payload_bytes,convert_to(j.payload_reference,'UTF8'))), \
                     payload_bytes=NULL,payload_reference=NULL,payload_scrubbed_at=clock_timestamp() \
                     FROM old WHERE j.job_id=old.job_id \
                     RETURNING old.*"
                }
                RetentionClass::PublishedOutboxBody => {
                    "WITH old AS (SELECT j.job_id,j.namespace,j.tenant,j.provider,j.effective_user, \
                     octet_length(o.body)::bigint AS removed FROM scheduler_outbox o \
                     JOIN scheduler_jobs j ON j.job_id=o.job_id WHERE o.delivery_id=$1 \
                     AND o.published_at IS NOT NULL AND o.body_scrubbed_at IS NULL \
                     AND o.published_at <= $2 - $3::bigint * interval '1 microsecond' \
                     AND (o.claim_expires_at IS NULL OR o.claim_expires_at <= clock_timestamp()) \
                     AND j.state IN ('succeeded','failed','expired','cancelled') AND j.lease_token IS NULL) \
                     UPDATE scheduler_outbox SET body=''::bytea,body_scrubbed_at=clock_timestamp() \
                     FROM old WHERE delivery_id=$1 RETURNING old.*"
                }
            };
            let Some(row) = sqlx::query(update)
                .bind(&id)
                .bind(now)
                .bind(window_us)
                .fetch_optional(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?
            else {
                batch.skipped += 1;
                continue;
            };
            let removed: i64 = row
                .try_get("removed")
                .map_err(|_| RetentionError::CorruptRow)?;
            batch.removed_bytes +=
                u64::try_from(removed).map_err(|_| RetentionError::CorruptRow)?;
            let action = match command.class {
                RetentionClass::TerminalJobPayload => "job-payload-scrubbed",
                RetentionClass::PublishedOutboxBody => "outbox-body-scrubbed",
            };
            sqlx::query("INSERT INTO scheduler_audit (namespace,tenant,provider,effective_user,job_id,actor,action,reason,retention_window_us,retention_removed_bytes,retention_delivery_id) \
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)")
                .bind(row.get::<String,_>("namespace")).bind(row.get::<String,_>("tenant"))
                .bind(row.get::<String,_>("provider")).bind(row.get::<String,_>("effective_user"))
                .bind(row.get::<String,_>("job_id")).bind(command.actor.as_str()).bind(action)
                .bind(command.reason.as_str()).bind(window_us).bind(removed)
                .bind((command.class == RetentionClass::PublishedOutboxBody).then_some(id.as_str()))
                .execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
            batch.scrubbed += 1;
        }
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(batch)
    }
}

fn cursor_time(
    value: std::time::SystemTime,
    subtract_us: i64,
) -> Result<DateTime<Utc>, RetentionError> {
    let (duration, negative) = match value.duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => (duration, false),
        Err(error) => (error.duration(), true),
    };
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return Err(RetentionError::InvalidCursor);
    }
    let mut micros =
        i64::try_from(duration.as_micros()).map_err(|_| RetentionError::InvalidCursor)?;
    if negative {
        micros = micros.checked_neg().ok_or(RetentionError::InvalidCursor)?;
    }
    // PostgreSQL starts at Julian day zero, 2,440,588 days before the
    // Unix epoch. Chrono has a lower minimum and a stricter upper bound.
    // Only the sweep anchor has a window subtracted in the candidate SQL.
    const POSTGRES_MIN_UNIX_MICROS: i64 = -2_440_588 * 86_400_000_000;
    if micros
        .checked_sub(subtract_us)
        .is_none_or(|cutoff| cutoff < POSTGRES_MIN_UNIX_MICROS)
    {
        return Err(RetentionError::InvalidCursor);
    }
    DateTime::from_timestamp_micros(micros).ok_or(RetentionError::InvalidCursor)
}
