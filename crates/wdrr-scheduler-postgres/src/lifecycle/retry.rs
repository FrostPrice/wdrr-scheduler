//! Fenced retry scheduling for a live started attempt.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    RetryError, RetryFuture, RetryOutcome, RetryPolicy, RetryRepository, StartedAttempt,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresRetryRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresRetryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed-aborted transitions with the original attempt, budget and delay.
    /// Readiness uses fresh database time; application delay selection is not repeated.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn schedule_inner(
        &self,
        attempt: &StartedAttempt,
        policy: RetryPolicy,
        delay: Duration,
    ) -> Result<RetryOutcome, TransactionFailure<RetryError>> {
        let delay = chrono::Duration::from_std(delay).map_err(|_| RetryError::InvalidDelay)?;
        if delay.num_microseconds().is_none_or(|micros| micros <= 0) {
            return Err(RetryError::InvalidDelay.into());
        }
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::schedule_locked(&mut tx, attempt, policy, delay).await;
        match &result {
            Ok(RetryOutcome::Scheduled) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn schedule_locked(
        tx: &mut Transaction<'_, Postgres>,
        attempt: &StartedAttempt,
        policy: RetryPolicy,
        delay: chrono::Duration,
    ) -> Result<RetryOutcome, TransactionFailure<RetryError>> {
        let claim = attempt.claim();
        let key = &claim.job.partition;
        let partition = sqlx::query(
            "SELECT in_flight \
            FROM scheduler_partitions \
            WHERE namespace = $1 \
                AND tenant = $2 AND provider = $3 \
            FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(RetryOutcome::StaleLease);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, next_sequence, pending_count \
            FROM scheduler_user_queues \
            WHERE namespace = $1 \
                AND tenant = $2 AND provider = $3 \
                AND effective_user = $4 \
            FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(RetryOutcome::StaleLease);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, \
            effective_user, user_sequence, lease_owner, \
            lease_token, \
            lease_expires_at, expires_at, cancellation_requested, attempt_started_at, \
            previous_attempts, transition_version \
            FROM scheduler_jobs \
            WHERE job_id = $1 \
            FOR UPDATE",
        )
        .bind(claim.job.id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(RetryOutcome::StaleLease);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != key.namespace.as_str()
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != key.tenant.as_str()
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != key.provider.as_str()
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != claim.job.effective_user.as_str()
            || job.try_get::<&str, _>("state").map_err(inconsistent)? != "leased"
            || job
                .try_get::<Option<&str>, _>("lease_owner")
                .map_err(inconsistent)?
                != Some(claim.worker.as_str())
            || job
                .try_get::<Option<&str>, _>("lease_token")
                .map_err(inconsistent)?
                != Some(claim.lease_token.as_str())
        {
            return Ok(RetryOutcome::StaleLease);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_none()
        {
            return Ok(RetryOutcome::NotStarted);
        }
        let attempts: i32 = job.try_get("previous_attempts").map_err(inconsistent)?;
        if attempts
            != i32::try_from(attempt.attempt_number().get())
                .map_err(|_| RetryError::InconsistentState)?
        {
            return Ok(RetryOutcome::StaleLease);
        }
        if job
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        {
            return Ok(RetryOutcome::CancellationRequested);
        }
        if attempts
            >= i32::try_from(policy.max_attempts()).map_err(|_| RetryError::InconsistentState)?
        {
            return Ok(RetryOutcome::AttemptsExhausted);
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let deadline: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        // Even a valid BIGINT delay may exceed the timestamp range.
        if deadline - now <= delay {
            return Ok(RetryOutcome::BusinessDeadlineElapsed);
        }
        let ready_at = now + delay;
        if job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .is_none_or(|expiry| expiry <= now)
        {
            return Ok(RetryOutcome::StaleLease);
        }
        crate::queue::lease::position(tx, &queue, &job, RetryError::InconsistentState).await?;
        if partition
            .try_get::<i32, _>("in_flight")
            .map_err(inconsistent)?
            <= 0
        {
            return Err(RetryError::InconsistentState.into());
        }
        let version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        // Retain a version for a terminal transition even if no claim follows.
        let next_version = version
            .checked_add(1)
            .filter(|value| *value < i64::MAX)
            .ok_or(RetryError::VersionExhausted)?;
        let changed = sqlx::query(
            "UPDATE scheduler_jobs \
            SET state = 'retry_wait', ready_at = $4, lease_owner = NULL, \
            lease_token = NULL, claimed_at = NULL, \
            lease_expires_at = NULL, handoff_expires_at = NULL, \
            max_lease_expires_at = NULL, start_budget_us = NULL, claim_rate_scope = NULL, \
            claim_rate_policy_version = NULL, attempt_started_at = NULL, transition_version = $5 \
            WHERE job_id = $1 AND lease_token = $2 AND lease_owner = $3 \
                AND state = 'leased' \
                AND attempt_started_at IS NOT NULL AND NOT cancellation_requested \
                AND lease_expires_at > clock_timestamp() AND expires_at > $4",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .bind(claim.worker.as_str())
        .bind(ready_at)
        .bind(next_version)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Ok(RetryOutcome::StaleLease);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions \
            SET in_flight = in_flight - 1 \
            WHERE namespace = $1 \
                AND tenant = $2 AND provider = $3 AND in_flight > 0",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(RetryError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action) \
            VALUES ($1, $2, $3, $4, $5, 'worker_retry')",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.id.as_str())
        .bind(claim.worker.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .is_none_or(|expiry| expiry <= after)
        {
            return Ok(RetryOutcome::StaleLease);
        }
        if deadline <= after {
            return Ok(RetryOutcome::BusinessDeadlineElapsed);
        }
        Ok(RetryOutcome::Scheduled)
    }
}

impl RetryRepository for PostgresRetryRepository {
    fn schedule_retry<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        policy: RetryPolicy,
        delay: Duration,
    ) -> RetryFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || self.schedule_inner(attempt, policy, delay),
            unavailable,
        ))
    }
}

fn unavailable(_: sqlx::Error) -> RetryError {
    RetryError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> RetryError {
    RetryError::InconsistentState
}
