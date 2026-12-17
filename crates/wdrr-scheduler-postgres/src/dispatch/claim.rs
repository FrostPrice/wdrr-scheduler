//! Authoritative fenced claim of a previously prepared FIFO head.

use super::cursor::Cursor;
use std::num::NonZeroU16;
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use sqlx::{Acquire, PgPool, Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{
    ApplicationReferenceId, ClaimError, ClaimFuture, ClaimOutcome, ClaimRepository, ClaimTiming,
    ClaimedJob, CoordinatorId, CreditDecision, CursorMove, EffectiveUserId, JobCost, JobId,
    JobPayload, LeaseToken, NewJob, OriginalUserId, PartitionKey, PayloadReferenceId, PreparedHead,
    QueueReadiness, SchedulerFence, WdrConfig, WdrCredit, Weight, WorkerId,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresClaimRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresClaimRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry known aborts with the original candidate, fence and lease token.
    /// An unavailable result that escapes still requires a fresh dispatch token.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn claim_inner(
        &self,
        key: &PartitionKey,
        owner: &CoordinatorId,
        fence: SchedulerFence,
        candidate: &PreparedHead,
        worker: &WorkerId,
        lease_token: &LeaseToken,
        timing: ClaimTiming,
    ) -> Result<ClaimOutcome, TransactionFailure<ClaimError>> {
        // The shared-rate recheck needs a fresh statement snapshot even
        // when the application pool defaults to a stronger isolation level.
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::claim_locked(
            &mut tx,
            key,
            owner,
            fence,
            candidate,
            worker,
            lease_token,
            timing,
        )
        .await;
        match &result {
            Ok(ClaimOutcome::Claimed(_) | ClaimOutcome::UserRateUnavailable) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                // ROLLBACK TO SAVEPOINT can leave the partition locked after
                // a later error. Finish the outer rollback before SKIP LOCKED
                // can run again. A failed rollback cannot authorize a retry.
                tx.rollback().await.map_err(|_| ClaimError::Unavailable)?;
            }
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn claim_locked(
        tx: &mut Transaction<'_, Postgres>,
        key: &PartitionKey,
        owner: &CoordinatorId,
        fence: SchedulerFence,
        candidate: &PreparedHead,
        worker: &WorkerId,
        lease_token: &LeaseToken,
        timing: ClaimTiming,
    ) -> Result<ClaimOutcome, TransactionFailure<ClaimError>> {
        let partition = sqlx::query(
            "SELECT mode, coordinator_owner, coordinator_fence, coordinator_expires_at, \
             base_quantum, max_weight, max_job_cost, max_deficit, user_rate_scope, \
             user_start_interval_us, \
             ring_cursor, ring_turn, ring_turn_end, provider_next_slot_at, max_in_flight, in_flight, \
             max_unstarted, unstarted FROM scheduler_partitions \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(ClaimOutcome::PartitionUnavailable);
        };
        let initial_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let expiry: Option<DateTime<Utc>> = partition
            .try_get("coordinator_expires_at")
            .map_err(inconsistent)?;
        if partition
            .try_get::<Option<&str>, _>("coordinator_owner")
            .map_err(inconsistent)?
            != Some(owner.as_str())
            || partition
                .try_get::<i64, _>("coordinator_fence")
                .map_err(inconsistent)?
                != fence.get() as i64
            || expiry.is_none_or(|value| value <= initial_now)
        {
            return Ok(ClaimOutcome::StaleCoordinator);
        }
        if !matches!(
            partition.try_get::<&str, _>("mode").map_err(inconsistent)?,
            "active" | "draining"
        ) {
            return Ok(ClaimOutcome::PartitionUnavailable);
        }
        let caller_cap = timing.max_unstarted();
        let stored_cap: i32 = partition.try_get("max_unstarted").map_err(inconsistent)?;
        if stored_cap <= 0 {
            return Err(ClaimError::InconsistentState.into());
        }
        // Durable policy is the global ceiling; a smaller caller cap remains
        // conservative without requiring exact equality after a policy update.
        let effective_cap = stored_cap.min(caller_cap);
        if partition
            .try_get::<i32, _>("in_flight")
            .map_err(inconsistent)?
            >= partition.try_get("max_in_flight").map_err(inconsistent)?
            || partition
                .try_get::<i32, _>("unstarted")
                .map_err(inconsistent)?
                >= effective_cap
        {
            return Ok(ClaimOutcome::CapacityUnavailable);
        }
        let provider_next: Option<DateTime<Utc>> = partition
            .try_get("provider_next_slot_at")
            .map_err(inconsistent)?;
        if provider_next.is_some_and(|due| due > initial_now) {
            return Ok(ClaimOutcome::RateUnavailable);
        }
        let scope: &str = partition.try_get("user_rate_scope").map_err(inconsistent)?;
        let (rate_tenant, rate_provider) = match scope {
            "provider" => (key.tenant.as_str(), key.provider.as_str()),
            "tenant" => (key.tenant.as_str(), ""),
            "namespace" => ("", ""),
            _ => return Err(ClaimError::InconsistentState.into()),
        };
        let mut cursor = Cursor::read(&partition).map_err(inconsistent)?;
        let rate_query = |sql: &'static str| {
            sqlx::query(sql)
                .bind(scope)
                .bind(key.namespace.as_str())
                .bind(rate_tenant)
                .bind(rate_provider)
                .bind(candidate.effective_user.as_str())
        };
        const LOCK_RATE: &str = "SELECT next_allowed_at, start_interval_us, policy_version \
             FROM scheduler_user_rates WHERE scope = $1 \
             AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5 \
             FOR UPDATE";
        let mut rate = rate_query(LOCK_RATE)
            .fetch_optional(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let head = if rate.is_none() && scope != "provider" {
            // An absent shared key is unlocked. Keep the partition fence but
            // make the queue and job locks releasable if a peer creates it.
            let mut savepoint = tx.begin().await.map_err(TransactionFailure::Storage)?;
            let head = lock_head(&mut savepoint, key, candidate, &cursor).await?;
            // Use a separate READ COMMITTED snapshot *after* the clock sample
            // so every start committed by that observation is visible.
            let appeared = head.is_some()
                && rate_query(
                    "SELECT 1 FROM scheduler_user_rates WHERE scope = $1 \
                     AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5",
                )
                .fetch_optional(&mut *savepoint)
                .await
                .map_err(TransactionFailure::Storage)?
                .is_some();
            if appeared {
                savepoint
                    .rollback()
                    .await
                    .map_err(TransactionFailure::Storage)?;
                rate = rate_query(LOCK_RATE)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(TransactionFailure::Storage)?;
                // Shared rates are never deleted. Fail closed on an unexpected
                // disappearance instead of restarting the lock sequence again.
                if rate.is_none() {
                    return Ok(ClaimOutcome::StaleCandidate);
                }
                lock_head(tx, key, candidate, &cursor).await?
            } else {
                savepoint
                    .commit()
                    .await
                    .map_err(TransactionFailure::Storage)?;
                head
            }
        } else {
            lock_head(tx, key, candidate, &cursor).await?
        };
        let Some(LockedHead {
            queue,
            job,
            sequence,
            now,
        }) = head
        else {
            return Ok(ClaimOutcome::StaleCandidate);
        };
        if expiry.is_none_or(|value| value <= now) {
            return Ok(ClaimOutcome::StaleCoordinator);
        }
        if provider_next.is_some_and(|due| due > now) {
            return Ok(ClaimOutcome::RateUnavailable);
        }
        let expires_at: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        let required_end = now
            .checked_add_signed(chrono::Duration::microseconds(timing.required_us()))
            .ok_or(ClaimError::InvalidLimits)?;
        if job.try_get::<&str, _>("job_id").map_err(inconsistent)? != candidate.job_id.as_str()
            || !matches!(
                job.try_get::<&str, _>("state").map_err(inconsistent)?,
                "pending" | "retry_wait"
            )
            || job
                .try_get::<bool, _>("cancellation_requested")
                .map_err(inconsistent)?
            || job
                .try_get::<DateTime<Utc>, _>("ready_at")
                .map_err(inconsistent)?
                > now
            || expires_at <= required_end
        {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        let config = WdrConfig::new(
            positive_u32(partition.try_get("base_quantum").map_err(inconsistent)?)?,
            positive_u32(partition.try_get("max_weight").map_err(inconsistent)?)?,
            positive_u32(partition.try_get("max_job_cost").map_err(inconsistent)?)?,
            positive_u64(partition.try_get("max_deficit").map_err(inconsistent)?)?,
        )
        .map_err(|_| ClaimError::InconsistentState)?;
        let weight = Weight::new(positive_u32(
            queue.try_get("weight").map_err(inconsistent)?,
        )?)
        .map_err(|_| ClaimError::InconsistentState)?;
        let mut credit = WdrCredit::restore(
            nonnegative_u64(queue.try_get("deficit").map_err(inconsistent)?)?,
            queue.try_get("visit_funded").map_err(inconsistent)?,
            config,
        )
        .map_err(|_| ClaimError::InconsistentState)?;
        if !credit.funded_visit() {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        let cost = JobCost::new(positive_u32(job.try_get("cost").map_err(inconsistent)?)?)
            .map_err(|_| ClaimError::InconsistentState)?;
        if credit
            .visit(config, weight, QueueReadiness::Ready(cost))
            .map_err(|_| ClaimError::InconsistentState)?
            != CreditDecision::Affordable
        {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        // A conflicting initial interval is a refusal only for a candidate
        // we could otherwise claim. Later versions override the defaults.
        let (user_blocked, policy_version) = if let Some(rate) = rate {
            let version: i64 = rate.try_get("policy_version").map_err(inconsistent)?;
            if version <= 0 {
                return Err(ClaimError::InconsistentState.into());
            }
            let blocked = rate
                .try_get::<Option<DateTime<Utc>>, _>("next_allowed_at")
                .map_err(inconsistent)?
                .is_some_and(|due| due > now);
            if !blocked
                && version == 1
                && rate
                    .try_get::<i64, _>("start_interval_us")
                    .map_err(inconsistent)?
                    != partition
                        .try_get::<i64, _>("user_start_interval_us")
                        .map_err(inconsistent)?
            {
                return Err(ClaimError::InvalidLimits.into());
            }
            (blocked, version)
        } else {
            (false, 1)
        };
        // Only a still-current funded head can yield its visit. A shared
        // slot may reopen before preparation, so persist the skip now.
        let movement = if user_blocked {
            credit.advance();
            CursorMove::Advance
        } else {
            // Leave room for both the claim and its terminal settlement,
            // and for the worker to record the next attempt.
            if job
                .try_get::<i64, _>("transition_version")
                .map_err(inconsistent)?
                >= i64::MAX - 1
                || job
                    .try_get::<i32, _>("previous_attempts")
                    .map_err(inconsistent)?
                    == i32::MAX
            {
                return Err(ClaimError::InconsistentState.into());
            }
            let next_cost =
                next_ready_cost(tx, key, candidate, sequence, &queue, now, required_end).await?;
            credit
                .commit_claim(config, cost, next_cost)
                .map_err(|_| ClaimError::InconsistentState)?
        };
        if movement == CursorMove::Advance {
            cursor
                .seek(tx, key, true, ClaimError::InconsistentState)
                .await?;
        }
        sqlx::query(
            "UPDATE scheduler_user_queues SET deficit = $5, visit_funded = $6 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(candidate.effective_user.as_str())
        .bind(i64::try_from(credit.deficit()).map_err(|_| ClaimError::InconsistentState)?)
        .bind(credit.funded_visit())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if user_blocked {
            if !cursor.persist(tx, key, owner, fence).await? {
                return Ok(ClaimOutcome::StaleCoordinator);
            }
            return Ok(ClaimOutcome::UserRateUnavailable);
        }
        // Even a valid i64 microsecond duration can exceed Chrono's range
        // when added to the clock. Bound both durations before addition.
        let remaining = expires_at - now;
        let deadline = |us| now + chrono::Duration::microseconds(us).min(remaining);
        let lease_end = deadline(timing.lease_us());
        let max_lease_end = deadline(timing.max_lease_us());
        let handoff_end = now
            .checked_add_signed(chrono::Duration::microseconds(timing.handoff_us()))
            .ok_or(ClaimError::InvalidLimits)?;

        let updated = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'leased', lease_owner = $2, lease_token = $3, \
             claimed_at = $4, lease_expires_at = $5, handoff_expires_at = $6, \
             start_budget_us = $9, claim_rate_scope = $10, \
             claim_rate_policy_version = $11, max_lease_expires_at = $12, \
             attempt_started_at = NULL, \
             transition_version = transition_version + 1 \
             WHERE job_id = $1 AND state IN ('pending', 'retry_wait') AND ready_at <= clock_timestamp() \
             AND expires_at > $7 AND expires_at > \
                 clock_timestamp() + ($8::bigint * interval '1 microsecond') \
             AND $6 > clock_timestamp() AND $5 > clock_timestamp() \
             AND NOT cancellation_requested",
        )
        .bind(candidate.job_id.as_str())
        .bind(worker.as_str())
        .bind(lease_token.as_str())
        .bind(now)
        .bind(lease_end)
        .bind(handoff_end)
        .bind(required_end)
        .bind(timing.required_us())
        .bind(timing.start_budget_us())
        .bind(scope)
        .bind(policy_version)
        .bind(max_lease_end)
        .execute(&mut **tx)
        .await
        .map_err(job_update_error)?;
        if updated.rows_affected() != 1 {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        let updated = sqlx::query(
            "UPDATE scheduler_partitions SET ring_cursor = $4, ring_turn = $5, ring_turn_end=$9, \
             in_flight = in_flight + 1, unstarted = unstarted + 1 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND mode IN ('active', 'draining') AND coordinator_owner = $6 AND coordinator_fence = $7 \
             AND coordinator_expires_at > clock_timestamp() \
             AND in_flight < max_in_flight AND unstarted < LEAST(max_unstarted, $8)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(cursor.position)
        .bind(cursor.turn)
        .bind(owner.as_str())
        .bind(fence.get() as i64)
        .bind(caller_cap)
        .bind(cursor.end)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Ok(ClaimOutcome::StaleCoordinator);
        }
        let claimed = ClaimedJob {
            job: decode_job(&job, key, candidate, cost, expires_at)?,
            worker: worker.clone(),
            lease_token: lease_token.clone(),
            lease_expires_at: SystemTime::from(lease_end),
            handoff_expires_at: SystemTime::from(handoff_end),
            previous_attempts: u32::try_from(
                job.try_get::<i32, _>("previous_attempts")
                    .map_err(inconsistent)?,
            )
            .map_err(|_| ClaimError::InconsistentState)?,
        };
        // A slow reservation write can consume the remaining fence,
        // handoff or business window after its WHERE clause succeeded.
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if expiry.is_none_or(|value| value <= after) {
            return Ok(ClaimOutcome::StaleCoordinator);
        }
        if handoff_end <= after
            || expires_at - after <= chrono::Duration::microseconds(timing.required_us())
        {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        Ok(ClaimOutcome::Claimed(Box::new(claimed)))
    }
}

impl ClaimRepository for PostgresClaimRepository {
    fn claim<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        candidate: &'a PreparedHead,
        worker: &'a WorkerId,
        lease_token: &'a LeaseToken,
        timing: ClaimTiming,
    ) -> ClaimFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || {
                self.claim_inner(
                    partition,
                    owner,
                    fence,
                    candidate,
                    worker,
                    lease_token,
                    timing,
                )
            },
            unavailable,
        ))
    }
}

struct LockedHead {
    queue: PgRow,
    job: PgRow,
    sequence: i64,
    now: DateTime<Utc>,
}

async fn lock_head(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    candidate: &PreparedHead,
    cursor: &Cursor,
) -> Result<Option<LockedHead>, TransactionFailure<ClaimError>> {
    let queue = sqlx::query(
        "SELECT ring_position, head_sequence, next_sequence, pending_count, held, weight, deficit, \
         visit_funded FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
         AND provider = $3 AND effective_user = $4 FOR UPDATE",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(candidate.effective_user.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    let Some(queue) = queue else {
        return Ok(None);
    };
    let position: i64 = queue.try_get("ring_position").map_err(inconsistent)?;
    if cursor.position != Some(position)
        || queue.try_get::<bool, _>("held").map_err(inconsistent)?
        || queue
            .try_get::<i64, _>("pending_count")
            .map_err(inconsistent)?
            <= 0
    {
        return Ok(None);
    }
    let sequence: i64 = queue
        .try_get::<Option<i64>, _>("head_sequence")
        .map_err(inconsistent)?
        .ok_or(ClaimError::InconsistentState)?;
    let job = sqlx::query(
        "SELECT user_sequence, job_id, state, ready_at, expires_at, cancellation_requested, cost, \
         original_user, application_reference, payload_kind, payload_version, \
         payload_bytes, payload_reference, previous_attempts, transition_version \
         FROM scheduler_jobs WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
         AND effective_user = $4 AND state IN ('pending', 'leased', 'retry_wait') \
         ORDER BY user_sequence LIMIT 1 FOR UPDATE",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(candidate.effective_user.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?
    .ok_or(ClaimError::InconsistentState)?;
    if job
        .try_get::<i64, _>("user_sequence")
        .map_err(inconsistent)?
        != sequence
    {
        return Err(ClaimError::InconsistentState.into());
    }
    // A concurrent rate writer can open the slot while we wait. Anchor
    // eligibility and the lease to the time after all blocking row locks.
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
    Ok(Some(LockedHead {
        queue,
        job,
        sequence,
        now,
    }))
}

fn unavailable(_: sqlx::Error) -> ClaimError {
    ClaimError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> ClaimError {
    ClaimError::InconsistentState
}
fn job_update_error(error: sqlx::Error) -> TransactionFailure<ClaimError> {
    match error.as_database_error().and_then(|db| db.constraint()) {
        Some("scheduler_jobs_unique_lease_token") => ClaimError::DuplicateLeaseToken.into(),
        Some("scheduler_jobs_one_lease_per_fifo") => ClaimError::InconsistentState.into(),
        _ => TransactionFailure::Storage(error),
    }
}
fn positive_u32(value: i32) -> Result<u32, ClaimError> {
    u32::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(ClaimError::InconsistentState)
}
fn positive_u64(value: i64) -> Result<u64, ClaimError> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(ClaimError::InconsistentState)
}
fn nonnegative_u64(value: i64) -> Result<u64, ClaimError> {
    u64::try_from(value).map_err(|_| ClaimError::InconsistentState)
}
async fn next_ready_cost(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    candidate: &PreparedHead,
    sequence: i64,
    queue: &PgRow,
    now: DateTime<Utc>,
    required_end: DateTime<Utc>,
) -> Result<Option<JobCost>, TransactionFailure<ClaimError>> {
    let next = sqlx::query(
        "SELECT user_sequence, cost, state, ready_at, expires_at, cancellation_requested FROM scheduler_jobs \
         WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
         AND user_sequence > $5 AND state IN ('pending', 'retry_wait', 'leased') \
         ORDER BY user_sequence LIMIT 1",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(candidate.effective_user.as_str())
    .bind(sequence)
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    // Even an unready successor counts toward the FIFO's active population.
    // Reject a lease that the same bounded check would refuse to settle.
    let pending: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
    let end: i64 = queue.try_get("next_sequence").map_err(inconsistent)?;
    let successor = next
        .as_ref()
        .map(|row| row.try_get("user_sequence"))
        .transpose()
        .map_err(inconsistent)?;
    if !crate::queue::lease::valid_prefix(sequence, successor, end, pending) {
        return Err(ClaimError::InconsistentState.into());
    }
    let Some(next) = next else { return Ok(None) };
    if !matches!(
        next.try_get::<&str, _>("state").map_err(inconsistent)?,
        "pending" | "retry_wait"
    ) || next
        .try_get::<bool, _>("cancellation_requested")
        .map_err(inconsistent)?
        || next
            .try_get::<DateTime<Utc>, _>("ready_at")
            .map_err(inconsistent)?
            > now
        || next
            .try_get::<DateTime<Utc>, _>("expires_at")
            .map_err(inconsistent)?
            <= required_end
    {
        return Ok(None);
    }
    Ok(Some(
        JobCost::new(positive_u32(next.try_get("cost").map_err(inconsistent)?)?)
            .map_err(|_| ClaimError::InconsistentState)?,
    ))
}

pub(crate) fn decode_job(
    row: &PgRow,
    key: &PartitionKey,
    candidate: &PreparedHead,
    cost: JobCost,
    expires_at: DateTime<Utc>,
) -> Result<NewJob, ClaimError> {
    let version = u16::try_from(
        row.try_get::<i32, _>("payload_version")
            .map_err(inconsistent)?,
    )
    .ok()
    .and_then(NonZeroU16::new)
    .ok_or(ClaimError::InconsistentState)?;
    let payload = match row
        .try_get::<&str, _>("payload_kind")
        .map_err(inconsistent)?
    {
        "inline" => JobPayload::Inline {
            version,
            bytes: row.try_get("payload_bytes").map_err(inconsistent)?,
        },
        "reference" => JobPayload::Reference {
            version,
            key: PayloadReferenceId::new(
                row.try_get::<String, _>("payload_reference")
                    .map_err(inconsistent)?,
            )
            .map_err(|_| ClaimError::InconsistentState)?,
        },
        _ => return Err(ClaimError::InconsistentState),
    };
    Ok(NewJob {
        id: JobId::new(row.try_get::<String, _>("job_id").map_err(inconsistent)?)
            .map_err(|_| ClaimError::InconsistentState)?,
        partition: key.clone(),
        effective_user: EffectiveUserId::new(candidate.effective_user.as_str())
            .map_err(|_| ClaimError::InconsistentState)?,
        original_user: row
            .try_get::<Option<String>, _>("original_user")
            .map_err(inconsistent)?
            .map(OriginalUserId::new)
            .transpose()
            .map_err(|_| ClaimError::InconsistentState)?,
        application_reference: ApplicationReferenceId::new(
            row.try_get::<String, _>("application_reference")
                .map_err(inconsistent)?,
        )
        .map_err(|_| ClaimError::InconsistentState)?,
        cost,
        payload,
        expires_at: SystemTime::from(expires_at),
    })
}
