//! Fenced, once-only release of an unstarted claim.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    ClaimedJob, DeclineError, DeclineFuture, DeclineOutcome, DeclineRepository, JobCost, WdrConfig,
    WdrCredit,
};

#[derive(Clone)]
pub struct PostgresDeclineRepository {
    pool: PgPool,
}

impl PostgresDeclineRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    async fn decline_inner(&self, claim: &ClaimedJob) -> Result<DeclineOutcome, DeclineError> {
        let key = &claim.job.partition;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let partition = sqlx::query(
            "SELECT base_quantum, max_weight, max_job_cost, max_deficit, \
             in_flight, unstarted FROM scheduler_partitions \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(partition) = partition else {
            return Ok(DeclineOutcome::StaleLease);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count, deficit, visit_funded \
             FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(queue) = queue else {
            return Ok(DeclineOutcome::StaleLease);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, \
             lease_owner, lease_token, attempt_started_at, cost \
             FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(claim.job.id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(job) = job else {
            return Ok(DeclineOutcome::StaleLease);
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
            return Ok(DeclineOutcome::StaleLease);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_some()
        {
            return Ok(DeclineOutcome::AlreadyStarted);
        }
        if queue
            .try_get::<Option<i64>, _>("head_sequence")
            .map_err(inconsistent)?
            != Some(job.try_get("user_sequence").map_err(inconsistent)?)
            || queue
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i32, _>("in_flight")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i32, _>("unstarted")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(DeclineError::InconsistentState);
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
        let truncated = credit
            .refund_unstarted(config, cost)
            .map_err(|_| DeclineError::InconsistentState)?
            + (old_deficit - bounded_deficit);

        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'pending', lease_owner = NULL, \
             lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, \
             transition_version = transition_version + 1 \
             WHERE job_id = $1 AND state = 'leased' AND lease_token = $2 \
             AND attempt_started_at IS NULL",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(DeclineError::InconsistentState);
        }
        sqlx::query(
            "UPDATE scheduler_user_queues SET deficit = $5 WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND effective_user = $4",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .bind(i64::try_from(credit.deficit()).map_err(|_| DeclineError::InconsistentState)?)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        sqlx::query(
            "UPDATE scheduler_partitions SET in_flight = in_flight - 1, \
             unstarted = unstarted - 1 WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action, reason) \
             VALUES ($1, $2, $3, $4, $5, 'unstarted_decline', $6)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.id.as_str())
        .bind(claim.worker.as_str())
        .bind(format!("truncated_credit={truncated}"))
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(DeclineOutcome::Declined {
            truncated_credit: truncated,
        })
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
