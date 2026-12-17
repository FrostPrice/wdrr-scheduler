//! Token-fenced renewal after a committed attempt marker.

use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    LeaseRenewalError, LeaseRenewalFuture, LeaseRenewalOutcome, LeaseRenewalRepository,
    StartedAttempt,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresLeaseRenewalRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresLeaseRenewalRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed-aborted renewals with the same token and stored lifetime cap.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn renew_inner(
        &self,
        attempt: &StartedAttempt,
        duration: Duration,
    ) -> Result<LeaseRenewalOutcome, TransactionFailure<LeaseRenewalError>> {
        let micros = i64::try_from(duration.as_micros())
            .ok()
            .filter(|value| *value > 0)
            .ok_or(LeaseRenewalError::InvalidDuration)?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::renew_locked(&mut tx, attempt, micros).await;
        match &result {
            Ok(LeaseRenewalOutcome::Renewed { .. }) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn renew_locked(
        tx: &mut Transaction<'_, Postgres>,
        attempt: &StartedAttempt,
        micros: i64,
    ) -> Result<LeaseRenewalOutcome, TransactionFailure<LeaseRenewalError>> {
        let claim = attempt.claim();
        let key = &claim.job.partition;
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, lease_owner, \
             lease_token, lease_expires_at, max_lease_expires_at, expires_at, \
             attempt_started_at, previous_attempts FROM scheduler_jobs \
             WHERE job_id = $1 AND state = 'leased' AND lease_token = $2 AND lease_owner = $3 \
             FOR UPDATE",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .bind(claim.worker.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(LeaseRenewalOutcome::StaleLease);
        };
        if job.try_get::<&str, _>("state").map_err(inconsistent)? != "leased"
            || job.try_get::<&str, _>("namespace").map_err(inconsistent)? != key.namespace.as_str()
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != key.tenant.as_str()
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != key.provider.as_str()
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != claim.job.effective_user.as_str()
            || job
                .try_get::<Option<&str>, _>("lease_owner")
                .map_err(inconsistent)?
                != Some(claim.worker.as_str())
            || job
                .try_get::<Option<&str>, _>("lease_token")
                .map_err(inconsistent)?
                != Some(claim.lease_token.as_str())
        {
            return Ok(LeaseRenewalOutcome::StaleLease);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_none()
        {
            return Ok(LeaseRenewalOutcome::NotStarted);
        }
        if job
            .try_get::<i32, _>("previous_attempts")
            .map_err(inconsistent)?
            != i32::try_from(attempt.attempt_number().get())
                .map_err(|_| LeaseRenewalError::InconsistentState)?
        {
            return Ok(LeaseRenewalOutcome::StaleLease);
        }
        let current: DateTime<Utc> = job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .ok_or(LeaseRenewalError::InconsistentState)?;
        let max: DateTime<Utc> = job
            .try_get::<Option<DateTime<Utc>>, _>("max_lease_expires_at")
            .map_err(inconsistent)?
            .ok_or(LeaseRenewalError::InconsistentState)?;
        let business: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if current <= now || business <= now || max <= now {
            return Ok(LeaseRenewalOutcome::StaleLease);
        }
        // A valid microsecond duration can exceed Chrono's timestamp range.
        let remaining = max.min(business) - now;
        let candidate = now + chrono::Duration::microseconds(micros).min(remaining);
        if candidate <= current {
            return Ok(LeaseRenewalOutcome::Unchanged {
                expires_at: SystemTime::from(current),
            });
        }
        let updated = sqlx::query(
            "UPDATE scheduler_jobs SET lease_expires_at = $4 WHERE job_id = $1 \
             AND state = 'leased' AND lease_token = $2 AND lease_owner = $3 \
             AND attempt_started_at IS NOT NULL AND lease_expires_at > clock_timestamp() \
             AND expires_at > clock_timestamp() AND $4 > clock_timestamp() \
             AND max_lease_expires_at >= $4",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .bind(claim.worker.as_str())
        .bind(candidate)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Ok(LeaseRenewalOutcome::StaleLease);
        }
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        // The old lease must still authorize renewal after the write,
        // even when the proposed extension would be live.
        if current <= after {
            return Ok(LeaseRenewalOutcome::StaleLease);
        }
        Ok(LeaseRenewalOutcome::Renewed {
            expires_at: SystemTime::from(candidate),
        })
    }
}

impl LeaseRenewalRepository for PostgresLeaseRenewalRepository {
    fn renew<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        duration: Duration,
    ) -> LeaseRenewalFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || self.renew_inner(attempt, duration),
            unavailable,
        ))
    }
}

fn unavailable(_: sqlx::Error) -> LeaseRenewalError {
    LeaseRenewalError::Unavailable
}

fn inconsistent(_: sqlx::Error) -> LeaseRenewalError {
    LeaseRenewalError::InconsistentState
}
