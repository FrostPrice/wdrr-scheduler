//! Fenced recovery of expired started attempts with remaining retry budget.

use std::{num::NonZeroU16, time::Duration};

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    JobId, RetryPolicy, StartedLeaseRecoveryBatch, StartedLeaseRecoveryError,
    StartedLeaseRecoveryFuture, StartedLeaseRecoveryRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresStartedLeaseRecoveryRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

struct Candidate {
    namespace: String,
    tenant: String,
    provider: String,
    user: String,
    job_id: String,
    token: String,
}

impl PostgresStartedLeaseRecoveryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed aborts per expired started lease with fresh readiness.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn recover_inner(
        &self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay: Duration,
    ) -> Result<StartedLeaseRecoveryBatch, StartedLeaseRecoveryError> {
        let delay = chrono::Duration::from_std(delay)
            .map_err(|_| StartedLeaseRecoveryError::InvalidDelay)?;
        if delay <= chrono::Duration::zero() {
            return Err(StartedLeaseRecoveryError::InvalidDelay);
        }
        let delay_us = delay
            .num_microseconds()
            .filter(|value| *value > 0)
            .ok_or(StartedLeaseRecoveryError::InvalidDelay)?;
        // Compare exact remaining microseconds. Adding a large delay to
        // the clock can overflow PostgreSQL before a candidate is found.
        let rows = sqlx::query(
            "SELECT namespace, tenant, provider, effective_user, job_id, lease_token \
             FROM scheduler_jobs WHERE state = 'leased' AND attempt_started_at IS NOT NULL \
             AND lease_expires_at <= statement_timestamp() AND expires_at > statement_timestamp() \
             AND NOT cancellation_requested AND previous_attempts < $1 \
             AND EXTRACT(EPOCH FROM expires_at - statement_timestamp()) * 1000000 > $3::bigint \
             ORDER BY lease_expires_at, job_id LIMIT $2",
        )
        .bind(
            i32::try_from(policy.max_attempts())
                .map_err(|_| StartedLeaseRecoveryError::InconsistentState)?,
        )
        .bind(i64::from(limit.get()))
        .bind(delay_us)
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let mut retried = Vec::with_capacity(rows.len());
        for row in rows {
            let candidate = Candidate {
                namespace: row.try_get("namespace").map_err(inconsistent)?,
                tenant: row.try_get("tenant").map_err(inconsistent)?,
                provider: row.try_get("provider").map_err(inconsistent)?,
                user: row.try_get("effective_user").map_err(inconsistent)?,
                job_id: row.try_get("job_id").map_err(inconsistent)?,
                token: row.try_get("lease_token").map_err(inconsistent)?,
            };
            if self.recover_one(&candidate, policy, delay).await? {
                retried.push(
                    JobId::new(candidate.job_id)
                        .map_err(|_| StartedLeaseRecoveryError::InconsistentState)?,
                );
            }
        }
        Ok(StartedLeaseRecoveryBatch { retried })
    }

    async fn recover_one(
        &self,
        c: &Candidate,
        policy: RetryPolicy,
        delay: chrono::Duration,
    ) -> Result<bool, StartedLeaseRecoveryError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.recover_one_inner(c, policy, delay),
            unavailable,
        )
        .await
    }

    async fn recover_one_inner(
        &self,
        c: &Candidate,
        policy: RetryPolicy,
        delay: chrono::Duration,
    ) -> Result<bool, TransactionFailure<StartedLeaseRecoveryError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::recover_one_locked(&mut tx, c, policy, delay).await;
        match &result {
            Ok(true) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn recover_one_locked(
        tx: &mut Transaction<'_, Postgres>,
        c: &Candidate,
        policy: RetryPolicy,
        delay: chrono::Duration,
    ) -> Result<bool, TransactionFailure<StartedLeaseRecoveryError>> {
        let partition = sqlx::query(
            "SELECT in_flight FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 FOR UPDATE",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(false);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, next_sequence, pending_count FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(&c.user)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else { return Ok(false) };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, lease_token, \
             lease_expires_at, expires_at, cancellation_requested, attempt_started_at, \
             previous_attempts, transition_version FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        ).bind(&c.job_id).fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(job) = job else { return Ok(false) };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != c.namespace
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != c.tenant
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != c.provider
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != c.user
            || job.try_get::<&str, _>("state").map_err(inconsistent)? != "leased"
            || job
                .try_get::<Option<&str>, _>("lease_token")
                .map_err(inconsistent)?
                != Some(&c.token)
            || job
                .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
                .map_err(inconsistent)?
                .is_none()
            || job
                .try_get::<bool, _>("cancellation_requested")
                .map_err(inconsistent)?
        {
            return Ok(false);
        }
        let attempts: i32 = job.try_get("previous_attempts").map_err(inconsistent)?;
        if attempts <= 0
            || attempts
                >= i32::try_from(policy.max_attempts())
                    .map_err(|_| StartedLeaseRecoveryError::InconsistentState)?
        {
            return Ok(false);
        }
        crate::queue::lease::position(
            tx,
            &queue,
            &job,
            StartedLeaseRecoveryError::InconsistentState,
        )
        .await?;
        if partition
            .try_get::<i32, _>("in_flight")
            .map_err(inconsistent)?
            <= 0
        {
            return Err(StartedLeaseRecoveryError::InconsistentState.into());
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let lease_expiry: Option<DateTime<Utc>> =
            job.try_get("lease_expires_at").map_err(inconsistent)?;
        let business_expiry: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        if lease_expiry.is_none_or(|value| value > now) || business_expiry - now <= delay {
            return Ok(false);
        }
        let ready_at = now + delay;
        let version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        // Retain a version for terminal expiry if the retry cannot be claimed.
        let next_version = version
            .checked_add(1)
            .filter(|value| *value < i64::MAX)
            .ok_or(StartedLeaseRecoveryError::VersionExhausted)?;
        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'retry_wait', ready_at = $3, lease_owner = NULL, \
             lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, handoff_expires_at = NULL, \
             max_lease_expires_at = NULL, start_budget_us = NULL, claim_rate_scope = NULL, \
             claim_rate_policy_version = NULL, attempt_started_at = NULL, transition_version = $4 \
             WHERE job_id = $1 AND lease_token = $2 AND state = 'leased' \
             AND lease_expires_at <= clock_timestamp() AND expires_at > $3 AND expires_at > clock_timestamp() \
             AND NOT cancellation_requested AND attempt_started_at IS NOT NULL",
        ).bind(&c.job_id).bind(&c.token).bind(ready_at).bind(next_version)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Ok(false);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET in_flight = in_flight - 1 WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND in_flight > 0",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(StartedLeaseRecoveryError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action) \
             VALUES ($1, $2, $3, $4, 'lease_reaper', 'started_lease_retry')",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(&c.job_id)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        // The audit can block past the deadline. Roll back the entire
        // transition so terminal recovery still sees the started lease.
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        Ok(after < business_expiry)
    }
}

impl StartedLeaseRecoveryRepository for PostgresStartedLeaseRecoveryRepository {
    fn recover_expired(
        &self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay: Duration,
    ) -> StartedLeaseRecoveryFuture<'_> {
        Box::pin(self.recover_inner(limit, policy, delay))
    }
}

fn unavailable(_: sqlx::Error) -> StartedLeaseRecoveryError {
    StartedLeaseRecoveryError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> StartedLeaseRecoveryError {
    StartedLeaseRecoveryError::InconsistentState
}
