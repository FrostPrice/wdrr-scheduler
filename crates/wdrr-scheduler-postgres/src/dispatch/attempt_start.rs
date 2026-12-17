//! Fenced worker attempt marker and atomic provider/user start-rate charge.

use std::time::SystemTime;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    AttemptStartBlock, AttemptStartError, AttemptStartFuture, AttemptStartOutcome,
    AttemptStartRepository, ClaimedJob, JobCost, PreparedHead, StartedAttempt,
};

use crate::{
    dispatch::decode_job,
    timestamp::checked_add_micros as slot_after,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};

// A provisional marker must never produce a StartedAttempt before commit.
enum StartDecision {
    Commit,
    StaleLease,
    AlreadyStarted,
    Blocked(AttemptStartBlock),
}

#[derive(Clone)]
pub struct PostgresAttemptStartRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresAttemptStartRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed-aborted starts, retaining the original claim/token.
    /// Unknown results never become authorization to call the handler again.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn start_inner(
        &self,
        claim: &ClaimedJob,
    ) -> Result<AttemptStartOutcome, TransactionFailure<AttemptStartError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::start_locked(&mut tx, claim).await;
        match &result {
            Ok(StartDecision::Commit) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                // A decline, next dispatch or retry can need the same locks.
                // Roll back provisional markers and rate changes first.
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        Ok(match result? {
            StartDecision::Commit => {
                let started = StartedAttempt::from_committed_start(claim.clone())
                    .map_err(|_| AttemptStartError::InconsistentState)?;
                AttemptStartOutcome::Started(Box::new(started))
            }
            StartDecision::StaleLease => AttemptStartOutcome::StaleLease,
            StartDecision::AlreadyStarted => AttemptStartOutcome::AlreadyStarted,
            StartDecision::Blocked(reason) => AttemptStartOutcome::Blocked(reason),
        })
    }

    async fn start_locked(
        tx: &mut Transaction<'_, Postgres>,
        claim: &ClaimedJob,
    ) -> Result<StartDecision, TransactionFailure<AttemptStartError>> {
        let key = &claim.job.partition;
        let partition = sqlx::query(
            "SELECT mode, user_rate_scope, user_start_interval_us, \
             provider_start_interval_us, provider_next_slot_at, unstarted \
             FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(StartDecision::StaleLease);
        };
        let mode: &str = partition.try_get("mode").map_err(inconsistent)?;
        if !matches!(mode, "active" | "draining") {
            return Ok(StartDecision::Blocked(AttemptStartBlock::PartitionMode));
        }
        let scope: &str = partition.try_get("user_rate_scope").map_err(inconsistent)?;
        let (rate_tenant, rate_provider) = match scope {
            "provider" => (key.tenant.as_str(), key.provider.as_str()),
            "tenant" => (key.tenant.as_str(), ""),
            "namespace" => ("", ""),
            _ => return Err(AttemptStartError::InconsistentState.into()),
        };
        let initial_user_interval: i64 = partition
            .try_get("user_start_interval_us")
            .map_err(inconsistent)?;
        let provider_interval: i64 = partition
            .try_get("provider_start_interval_us")
            .map_err(inconsistent)?;
        if initial_user_interval <= 0 || provider_interval <= 0 {
            return Err(AttemptStartError::InconsistentState.into());
        }

        // Insert the absent scoped row before queue/job locks. A concurrent
        // partition using the same scoped user serializes on this row.
        sqlx::query(
            "INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, \
             effective_user, start_interval_us) VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (scope, namespace, tenant, provider, effective_user) DO NOTHING",
        )
        .bind(scope)
        .bind(key.namespace.as_str())
        .bind(rate_tenant)
        .bind(rate_provider)
        .bind(claim.job.effective_user.as_str())
        .bind(initial_user_interval)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let rate = sqlx::query(
            "SELECT start_interval_us, next_allowed_at, policy_version \
             FROM scheduler_user_rates WHERE scope = $1 AND namespace = $2 AND tenant = $3 \
             AND provider = $4 AND effective_user = $5 FOR UPDATE",
        )
        .bind(scope)
        .bind(key.namespace.as_str())
        .bind(rate_tenant)
        .bind(rate_provider)
        .bind(claim.job.effective_user.as_str())
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let user_interval: i64 = rate.try_get("start_interval_us").map_err(inconsistent)?;
        if user_interval <= 0 {
            return Err(AttemptStartError::InconsistentState.into());
        }
        let user_version: i64 = rate.try_get("policy_version").map_err(inconsistent)?;
        if user_version <= 0 {
            return Err(AttemptStartError::InconsistentState.into());
        }
        let queue = sqlx::query(
            "SELECT head_sequence, next_sequence, pending_count, held FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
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
            return Ok(StartDecision::StaleLease);
        };
        let job = sqlx::query(
            "SELECT job_id, namespace, tenant, provider, effective_user, user_sequence, state, \
             lease_owner, lease_token, lease_expires_at, handoff_expires_at, expires_at, \
             cancellation_requested, previous_attempts, attempt_started_at, start_budget_us, \
             claim_rate_scope, claim_rate_policy_version, cost, original_user, \
             application_reference, payload_kind, payload_version, payload_bytes, \
             payload_reference, handoff_displaced, transition_version \
             FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(claim.job.id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(StartDecision::StaleLease);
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
            return Ok(StartDecision::StaleLease);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_some()
        {
            return Ok(StartDecision::AlreadyStarted);
        }
        let cost = u32::try_from(job.try_get::<i32, _>("cost").map_err(inconsistent)?)
            .ok()
            .and_then(|value| JobCost::new(value).ok())
            .ok_or(AttemptStartError::InconsistentState)?;
        let stored_job = decode_job(
            &job,
            key,
            &PreparedHead {
                effective_user: claim.job.effective_user.clone(),
                job_id: claim.job.id.clone(),
            },
            cost,
            job.try_get("expires_at").map_err(inconsistent)?,
        )
        .map_err(|_| AttemptStartError::InconsistentState)?;
        if stored_job != claim.job {
            return Ok(StartDecision::StaleLease);
        }
        if job
            .try_get::<i32, _>("previous_attempts")
            .map_err(inconsistent)?
            != i32::try_from(claim.previous_attempts)
                .map_err(|_| AttemptStartError::InconsistentState)?
            || job
                .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
                .map_err(inconsistent)?
                .map(SystemTime::from)
                != Some(claim.lease_expires_at)
            || job
                .try_get::<Option<DateTime<Utc>>, _>("handoff_expires_at")
                .map_err(inconsistent)?
                .map(SystemTime::from)
                != Some(claim.handoff_expires_at)
            || SystemTime::from(
                job.try_get::<DateTime<Utc>, _>("expires_at")
                    .map_err(inconsistent)?,
            ) != claim.job.expires_at
            || queue
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Ok(StartDecision::StaleLease);
        }
        // Only a matching claim may decline a displaced handoff. Its old
        // token remains current whether or not the earlier head has left.
        let displaced: bool = job.try_get("handoff_displaced").map_err(inconsistent)?;
        if !displaced
            && queue
                .try_get::<Option<i64>, _>("head_sequence")
                .map_err(inconsistent)?
                != Some(
                    job.try_get::<i64, _>("user_sequence")
                        .map_err(inconsistent)?,
                )
        {
            return Ok(StartDecision::StaleLease);
        }
        if job
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        {
            return Ok(StartDecision::Blocked(AttemptStartBlock::Cancellation));
        }
        if displaced {
            return Ok(StartDecision::Blocked(AttemptStartBlock::DisplacedHandoff));
        }
        // Claim and start are separate transactions. Recheck that the
        // current FIFO still allows this lease to be settled before a call.
        crate::queue::lease::position(tx, &queue, &job, AttemptStartError::InconsistentState)
            .await?;
        if job
            .try_get::<i64, _>("transition_version")
            .map_err(inconsistent)?
            == i64::MAX
        {
            return Err(AttemptStartError::InconsistentState.into());
        }
        let budget: i64 = job
            .try_get::<Option<i64>, _>("start_budget_us")
            .map_err(inconsistent)?
            .ok_or(AttemptStartError::InconsistentState)?;
        if budget <= 0 {
            return Err(AttemptStartError::InconsistentState.into());
        }
        let deadline_budget = chrono::Duration::microseconds(budget);
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if queue.try_get::<bool, _>("held").map_err(inconsistent)? {
            return Ok(StartDecision::Blocked(AttemptStartBlock::QueueHeld));
        }
        // The locked job has already matched all three claim deadlines.
        let deadline_block = |at: DateTime<Utc>| -> Result<_, AttemptStartError> {
            let end = at
                .checked_add_signed(deadline_budget)
                .ok_or(AttemptStartError::InconsistentState)?;
            Ok(if claim.job.expires_at <= SystemTime::from(end) {
                Some(AttemptStartBlock::BusinessDeadline)
            } else if claim.handoff_expires_at <= SystemTime::from(at) {
                Some(AttemptStartBlock::HandoffExpired)
            } else if claim.lease_expires_at <= SystemTime::from(end) {
                Some(AttemptStartBlock::LeaseBudget)
            } else {
                None
            })
        };
        if let Some(block) = deadline_block(now)? {
            return Ok(StartDecision::Blocked(block));
        }
        if job
            .try_get::<Option<&str>, _>("claim_rate_scope")
            .map_err(inconsistent)?
            != Some(scope)
            || job
                .try_get::<Option<i64>, _>("claim_rate_policy_version")
                .map_err(inconsistent)?
                != Some(
                    rate.try_get::<i64, _>("policy_version")
                        .map_err(inconsistent)?,
                )
            || (user_version == 1 && user_interval != initial_user_interval)
        {
            return Ok(StartDecision::Blocked(AttemptStartBlock::PolicyChanged));
        }
        let provider_next: Option<DateTime<Utc>> = partition
            .try_get("provider_next_slot_at")
            .map_err(inconsistent)?;
        if provider_next.is_some_and(|due| due > now) {
            return Ok(StartDecision::Blocked(AttemptStartBlock::ProviderRate));
        }
        let user_next: Option<DateTime<Utc>> =
            rate.try_get("next_allowed_at").map_err(inconsistent)?;
        if user_next.is_some_and(|due| due > now) {
            return Ok(StartDecision::Blocked(AttemptStartBlock::UserRate));
        }
        if job
            .try_get::<i32, _>("previous_attempts")
            .map_err(inconsistent)?
            == i32::MAX
            || partition
                .try_get::<i32, _>("unstarted")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(AttemptStartError::InconsistentState.into());
        }
        // This final job write checks the live clock again.
        let marker: Option<DateTime<Utc>> = sqlx::query_scalar(
            "UPDATE scheduler_jobs SET attempt_started_at = clock_timestamp(), \
             previous_attempts = previous_attempts + 1 \
             WHERE job_id = $1 AND state = 'leased' AND lease_token = $2 \
             AND lease_owner = $3 AND attempt_started_at IS NULL \
             AND handoff_expires_at > clock_timestamp() \
             AND lease_expires_at > clock_timestamp() + ($4::bigint * interval '1 microsecond') \
             AND expires_at > clock_timestamp() + ($4::bigint * interval '1 microsecond') \
             AND NOT cancellation_requested RETURNING attempt_started_at",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .bind(claim.worker.as_str())
        .bind(budget)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(marker) = marker else {
            return Ok(StartDecision::Blocked(AttemptStartBlock::LeaseBudget));
        };
        // A trigger or slow database write can delay this transaction beyond
        // the WHERE-clause clock checks. Recheck after the write and roll it
        // back if the handoff or remaining lease budget was exhausted.
        let post_write_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let rate_anchor = post_write_now.max(marker);
        if let Some(block) = deadline_block(rate_anchor)? {
            return Ok(StartDecision::Blocked(block));
        }
        // An interval accepted earlier can now cross the exportable year limit.
        // Preserve committed spacing even if the database clock moved backwards.
        let next = |old: Option<DateTime<Utc>>, interval| {
            slot_after(rate_anchor.max(old.unwrap_or(rate_anchor)), interval)
        };
        let (Some(provider_slot), Some(user_slot)) = (
            next(provider_next, provider_interval),
            next(user_next, user_interval),
        ) else {
            return Err(AttemptStartError::RateSlotOutOfRange.into());
        };
        let updated = sqlx::query(
            "UPDATE scheduler_partitions SET unstarted = unstarted - 1, \
             provider_last_start_at = $4, provider_next_slot_at = $5 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND unstarted > 0",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(rate_anchor)
        .bind(provider_slot)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(AttemptStartError::InconsistentState.into());
        }
        let updated = sqlx::query(
            "UPDATE scheduler_user_rates SET last_start_at = $6, next_allowed_at = $7 \
             WHERE scope = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 \
             AND effective_user = $5",
        )
        .bind(scope)
        .bind(key.namespace.as_str())
        .bind(rate_tenant)
        .bind(rate_provider)
        .bind(claim.job.effective_user.as_str())
        .bind(rate_anchor)
        .bind(user_slot)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(AttemptStartError::InconsistentState.into());
        }
        // Either rate write can stall after the marker check. Roll back both
        // charges, the attempt marker and the unstarted decrement together.
        let after_rates: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if let Some(block) = deadline_block(after_rates)? {
            return Ok(StartDecision::Blocked(block));
        }
        Ok(StartDecision::Commit)
    }
}

impl AttemptStartRepository for PostgresAttemptStartRepository {
    fn start<'a>(&'a self, claim: &'a ClaimedJob) -> AttemptStartFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || self.start_inner(claim),
            unavailable,
        ))
    }
}

fn unavailable(_: sqlx::Error) -> AttemptStartError {
    AttemptStartError::Unavailable
}

fn inconsistent(_: sqlx::Error) -> AttemptStartError {
    AttemptStartError::InconsistentState
}
