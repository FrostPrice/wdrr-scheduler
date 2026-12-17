//! Fenced, once-only release of an unstarted claim.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    ClaimedJob, DeclineError, DeclineFuture, DeclineOutcome, DeclineRepository, EffectiveUserId,
    JobCost, JobId, LeaseToken, PartitionKey, WdrConfig, WdrCredit, WorkerId,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

pub(crate) enum ReleaseOutcome {
    Released(u64),
    Stale,
    AlreadyStarted,
    CancellationRequested,
    NotDue,
}

#[derive(Clone)]
pub struct PostgresDeclineRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresDeclineRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed-aborted unstarted releases with the original token.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn decline_inner(&self, claim: &ClaimedJob) -> Result<DeclineOutcome, DeclineError> {
        match self
            .release(
                &claim.job.partition,
                &claim.job.effective_user,
                &claim.job.id,
                &claim.worker,
                &claim.lease_token,
                false,
            )
            .await?
        {
            ReleaseOutcome::Released(truncated_credit) => {
                Ok(DeclineOutcome::Declined { truncated_credit })
            }
            ReleaseOutcome::Stale | ReleaseOutcome::NotDue => Ok(DeclineOutcome::StaleLease),
            ReleaseOutcome::AlreadyStarted => Ok(DeclineOutcome::AlreadyStarted),
            ReleaseOutcome::CancellationRequested => Ok(DeclineOutcome::CancellationRequested),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn release(
        &self,
        key: &PartitionKey,
        user: &EffectiveUserId,
        job_id: &JobId,
        worker: &WorkerId,
        lease_token: &LeaseToken,
        expired_only: bool,
    ) -> Result<ReleaseOutcome, DeclineError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.release_inner(key, user, job_id, worker, lease_token, expired_only),
            unavailable,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn release_inner(
        &self,
        key: &PartitionKey,
        user: &EffectiveUserId,
        job_id: &JobId,
        worker: &WorkerId,
        lease_token: &LeaseToken,
        expired_only: bool,
    ) -> Result<ReleaseOutcome, TransactionFailure<DeclineError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::release_locked(
            &mut tx,
            key,
            user,
            job_id,
            worker,
            lease_token,
            expired_only,
        )
        .await;
        match &result {
            Ok(ReleaseOutcome::Released(_)) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn release_locked(
        tx: &mut Transaction<'_, Postgres>,
        key: &PartitionKey,
        user: &EffectiveUserId,
        job_id: &JobId,
        worker: &WorkerId,
        lease_token: &LeaseToken,
        expired_only: bool,
    ) -> Result<ReleaseOutcome, TransactionFailure<DeclineError>> {
        let partition = sqlx::query(
            "SELECT base_quantum, max_weight, max_job_cost, max_deficit, \
             in_flight, unstarted FROM scheduler_partitions \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(ReleaseOutcome::Stale);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, next_sequence, pending_count, deficit, visit_funded \
             FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(user.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(ReleaseOutcome::Stale);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, \
             lease_owner, lease_token, attempt_started_at, handoff_expires_at, \
             expires_at, cancellation_requested, cost, handoff_displaced, transition_version \
             FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(job_id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(ReleaseOutcome::Stale);
        };
        if job.try_get::<&str, _>("state").map_err(inconsistent)? != "leased"
            || job.try_get::<&str, _>("namespace").map_err(inconsistent)? != key.namespace.as_str()
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != key.tenant.as_str()
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != key.provider.as_str()
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != user.as_str()
            || job
                .try_get::<Option<&str>, _>("lease_owner")
                .map_err(inconsistent)?
                != Some(worker.as_str())
            || job
                .try_get::<Option<&str>, _>("lease_token")
                .map_err(inconsistent)?
                != Some(lease_token.as_str())
        {
            return Ok(ReleaseOutcome::Stale);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_some()
        {
            return Ok(ReleaseOutcome::AlreadyStarted);
        }
        if job
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        {
            return Ok(ReleaseOutcome::CancellationRequested);
        }
        if expired_only {
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut **tx)
                .await
                .map_err(TransactionFailure::Storage)?;
            if job
                .try_get::<Option<DateTime<Utc>>, _>("handoff_expires_at")
                .map_err(inconsistent)?
                .is_none_or(|expiry| expiry > now)
                || job
                    .try_get::<DateTime<Utc>, _>("expires_at")
                    .map_err(inconsistent)?
                    <= now
            {
                return Ok(ReleaseOutcome::NotDue);
            }
        }
        let position =
            crate::queue::lease::position(tx, &queue, &job, DeclineError::InconsistentState)
                .await?;
        // A pending job still needs at least one terminal transition.
        if job
            .try_get::<i64, _>("transition_version")
            .map_err(inconsistent)?
            >= i64::MAX - 1
            || partition
                .try_get::<i32, _>("in_flight")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i32, _>("unstarted")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(DeclineError::InconsistentState.into());
        }
        let positive = |value: i32| u32::try_from(value).ok().filter(|v| *v > 0);
        let config = WdrConfig::new(
            positive(partition.try_get("base_quantum").map_err(inconsistent)?)
                .ok_or(DeclineError::InconsistentState)?,
            positive(partition.try_get("max_weight").map_err(inconsistent)?)
                .ok_or(DeclineError::InconsistentState)?,
            positive(partition.try_get("max_job_cost").map_err(inconsistent)?)
                .ok_or(DeclineError::InconsistentState)?,
            u64::try_from(
                partition
                    .try_get::<i64, _>("max_deficit")
                    .map_err(inconsistent)?,
            )
            .map_err(|_| DeclineError::InconsistentState)?,
        )
        .map_err(|_| DeclineError::InconsistentState)?;
        let cost = JobCost::new(
            positive(job.try_get("cost").map_err(inconsistent)?)
                .ok_or(DeclineError::InconsistentState)?,
        )
        .map_err(|_| DeclineError::InconsistentState)?;
        let old_deficit = u64::try_from(queue.try_get::<i64, _>("deficit").map_err(inconsistent)?)
            .map_err(|_| DeclineError::InconsistentState)?;
        // A policy may have reduced the cap since claim. Preserve only credit
        // under the current cap, and audit the truncated part below.
        let bounded_deficit = old_deficit.min(config.max_deficit());
        let mut credit = WdrCredit::restore(
            bounded_deficit,
            queue.try_get("visit_funded").map_err(inconsistent)?,
            config,
        )
        .map_err(|_| DeclineError::InconsistentState)?;
        // The restored head may already have left. Returning to the front
        // does not restore the funded visit discarded by repair.
        let displaced: bool = job.try_get("handoff_displaced").map_err(inconsistent)?;
        let truncated = if position.is_head && !displaced {
            credit
                .refund_unstarted(config, cost)
                .map_err(|_| DeclineError::InconsistentState)?
        } else {
            u64::from(cost.get())
        } + (old_deficit - bounded_deficit);

        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'pending', handoff_displaced = false, lease_owner = NULL, \
             lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, \
             transition_version = transition_version + 1 \
             WHERE job_id = $1 AND state = 'leased' AND lease_token = $2 \
             AND attempt_started_at IS NULL AND NOT cancellation_requested",
        )
        .bind(job_id.as_str())
        .bind(lease_token.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(DeclineError::InconsistentState.into());
        }
        sqlx::query(
            "UPDATE scheduler_user_queues SET deficit = $5 WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND effective_user = $4",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(user.as_str())
        .bind(i64::try_from(credit.deficit()).map_err(|_| DeclineError::InconsistentState)?)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "UPDATE scheduler_partitions SET in_flight = in_flight - 1, \
             unstarted = unstarted - 1 WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action, reason) \
             VALUES ($1, $2, $3, $4, $5, 'unstarted_decline', $6)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(job_id.as_str())
        .bind(if expired_only { "handoff_reaper" } else { worker.as_str() })
        .bind(format!("truncated_credit={truncated}"))
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if expired_only {
            // Keep credit, reservations and the lease intact for leased
            // expiry if the business window closed during release.
            let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut **tx)
                .await
                .map_err(TransactionFailure::Storage)?;
            if job
                .try_get::<DateTime<Utc>, _>("expires_at")
                .map_err(inconsistent)?
                <= after
            {
                return Ok(ReleaseOutcome::NotDue);
            }
        }
        Ok(ReleaseOutcome::Released(truncated))
    }
}

impl DeclineRepository for PostgresDeclineRepository {
    fn decline<'a>(&'a self, claim: &'a ClaimedJob) -> DeclineFuture<'a> {
        Box::pin(self.decline_inner(claim))
    }
}

fn unavailable(_: sqlx::Error) -> DeclineError {
    DeclineError::Unavailable
}

fn inconsistent(_: sqlx::Error) -> DeclineError {
    DeclineError::InconsistentState
}
