//! Authoritative fenced claim of a previously prepared FIFO head.

use std::num::NonZeroU16;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{
    ApplicationReferenceId, ClaimError, ClaimFuture, ClaimOutcome, ClaimRepository, ClaimedJob,
    CoordinatorId, CreditDecision, CursorMove, EffectiveUserId, ExecutionTiming, HandoffLimits,
    JobCost, JobId, JobPayload, LeaseToken, NewJob, OriginalUserId, PartitionKey,
    PayloadReferenceId, PreparedHead, QueueReadiness, SchedulerFence, WdrConfig, WdrCredit, Weight,
    WorkerId,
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
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> Result<ClaimOutcome, TransactionFailure<ClaimError>> {
        let lease_us = floor_micros(timing.lease_duration())?;
        let max_lease_us = floor_micros(timing.max_lease_lifetime())?;
        if lease_us <= 0 || max_lease_us < lease_us {
            return Err(ClaimError::InvalidLimits.into());
        }
        let handoff_us = exact_micros(handoff.handoff_timeout())?;
        let required_us = ceil_micros(handoff.handoff_timeout())?
            .checked_add(ceil_micros(timing.handler_timeout())?)
            .and_then(|sum| sum.checked_add(ceil_micros(handoff.safety_margin()).ok()?))
            .ok_or(ClaimError::InvalidLimits)?;
        if required_us > lease_us {
            return Err(ClaimError::InvalidLimits.into());
        }

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let partition = sqlx::query(
            "SELECT mode, coordinator_owner, coordinator_fence, coordinator_expires_at, \
             base_quantum, max_weight, max_job_cost, max_deficit, user_rate_scope, \
             user_start_interval_us, \
             ring_cursor, ring_turn, provider_next_slot_at, max_in_flight, in_flight, \
             max_unstarted, unstarted FROM scheduler_partitions \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(ClaimOutcome::PartitionUnavailable);
        };
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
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
            || expiry.is_none_or(|value| value <= now)
        {
            return Ok(ClaimOutcome::StaleCoordinator);
        }
        if !matches!(
            partition.try_get::<&str, _>("mode").map_err(inconsistent)?,
            "active" | "draining"
        ) {
            return Ok(ClaimOutcome::PartitionUnavailable);
        }
        let caller_cap =
            i32::try_from(handoff.max_unstarted()).map_err(|_| ClaimError::InvalidLimits)?;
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
        if partition
            .try_get::<Option<DateTime<Utc>>, _>("provider_next_slot_at")
            .map_err(inconsistent)?
            .is_some_and(|due| due > now)
        {
            return Ok(ClaimOutcome::RateUnavailable);
        }
        let scope: &str = partition.try_get("user_rate_scope").map_err(inconsistent)?;
        let (rate_tenant, rate_provider) = match scope {
            "provider" => (key.tenant.as_str(), key.provider.as_str()),
            "tenant" => (key.tenant.as_str(), ""),
            "namespace" => ("", ""),
            _ => return Err(ClaimError::InconsistentState.into()),
        };
        let rate = sqlx::query(
            "SELECT next_allowed_at, start_interval_us, policy_version \
             FROM scheduler_user_rates WHERE scope = $1 \
             AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5 \
             FOR UPDATE",
        )
        .bind(scope)
        .bind(key.namespace.as_str())
        .bind(rate_tenant)
        .bind(rate_provider)
        .bind(candidate.effective_user.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if rate
            .as_ref()
            .map(|row| row.try_get::<Option<DateTime<Utc>>, _>("next_allowed_at"))
            .transpose()
            .map_err(inconsistent)?
            .flatten()
            .is_some_and(|due| due > now)
        {
            return Ok(ClaimOutcome::RateUnavailable);
        }
        let policy_version = if let Some(ref rate) = rate {
            // Version one still detects conflicting initial partition defaults.
            // An audited later version is the shared key's explicit policy.
            if rate
                .try_get::<i64, _>("policy_version")
                .map_err(inconsistent)?
                == 1
                && rate
                    .try_get::<i64, _>("start_interval_us")
                    .map_err(inconsistent)?
                    != partition
                        .try_get::<i64, _>("user_start_interval_us")
                        .map_err(inconsistent)?
            {
                return Err(ClaimError::InvalidLimits.into());
            }
            rate.try_get::<i64, _>("policy_version")
                .map_err(inconsistent)?
        } else {
            1
        };
        if policy_version <= 0 {
            return Err(ClaimError::InconsistentState.into());
        }

        let queue = sqlx::query(
            "SELECT ring_position, head_sequence, pending_count, held, weight, deficit, \
             visit_funded FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(candidate.effective_user.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(ClaimOutcome::StaleCandidate);
        };
        let position: i64 = queue.try_get("ring_position").map_err(inconsistent)?;
        if partition
            .try_get::<Option<i64>, _>("ring_cursor")
            .map_err(inconsistent)?
            != Some(position)
            || queue.try_get::<bool, _>("held").map_err(inconsistent)?
            || queue
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        let sequence: i64 = queue
            .try_get::<Option<i64>, _>("head_sequence")
            .map_err(inconsistent)?
            .ok_or(ClaimError::InconsistentState)?;
        let job = sqlx::query(
            "SELECT job_id, state, ready_at, expires_at, cancellation_requested, cost, \
             original_user, application_reference, payload_kind, payload_version, \
             payload_bytes, payload_reference, previous_attempts \
             FROM scheduler_jobs WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND effective_user = $4 AND user_sequence = $5 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(candidate.effective_user.as_str())
        .bind(sequence)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or(ClaimError::InconsistentState)?;
        let expires_at: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        let required_end = now
            .checked_add_signed(chrono::Duration::microseconds(required_us))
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
        let next_cost = next_ready_cost(&mut tx, key, candidate, sequence, now).await?;
        let movement = credit
            .commit_claim(config, cost, next_cost)
            .map_err(|_| ClaimError::InconsistentState)?;
        let (cursor, turn) = match movement {
            CursorMove::Retain => (
                Some(position),
                partition
                    .try_get::<i64, _>("ring_turn")
                    .map_err(inconsistent)?,
            ),
            CursorMove::Advance => {
                let next = active_position(&mut tx, key, position, true).await?;
                if let Some(next) = next {
                    (
                        Some(next),
                        partition.try_get("ring_turn").map_err(inconsistent)?,
                    )
                } else {
                    let first = active_position(&mut tx, key, i64::MIN, false).await?;
                    let turn: i64 = partition.try_get("ring_turn").map_err(inconsistent)?;
                    (
                        first,
                        turn.checked_add(1).ok_or(ClaimError::InconsistentState)?,
                    )
                }
            }
        };
        let lease_end = now
            .checked_add_signed(chrono::Duration::microseconds(lease_us))
            .ok_or(ClaimError::InvalidLimits)?
            .min(expires_at);
        let max_lease_end = now
            .checked_add_signed(chrono::Duration::microseconds(max_lease_us))
            .ok_or(ClaimError::InvalidLimits)?
            .min(expires_at);
        let handoff_end = now
            .checked_add_signed(chrono::Duration::microseconds(handoff_us))
            .ok_or(ClaimError::InvalidLimits)?;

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
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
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
        .bind(required_us)
        .bind(
            ceil_micros(timing.handler_timeout())?
                .checked_add(ceil_micros(handoff.safety_margin())?)
                .ok_or(ClaimError::InvalidLimits)?,
        )
        .bind(scope)
        .bind(policy_version)
        .bind(max_lease_end)
        .execute(&mut *tx)
        .await
        .map_err(job_update_error)?;
        if updated.rows_affected() != 1 {
            return Ok(ClaimOutcome::StaleCandidate);
        }
        let updated = sqlx::query(
            "UPDATE scheduler_partitions SET ring_cursor = $4, ring_turn = $5, \
             in_flight = in_flight + 1, unstarted = unstarted + 1 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND mode IN ('active', 'draining') AND coordinator_owner = $6 AND coordinator_fence = $7 \
             AND coordinator_expires_at > clock_timestamp() \
             AND in_flight < max_in_flight AND unstarted < LEAST(max_unstarted, $8)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(cursor)
        .bind(turn)
        .bind(owner.as_str())
        .bind(fence.get() as i64)
        .bind(caller_cap)
        .execute(&mut *tx)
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
        tx.commit().await.map_err(TransactionFailure::Storage)?;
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
        timing: ExecutionTiming,
        handoff: HandoffLimits,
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
                    handoff,
                )
            },
            unavailable,
        ))
    }
}

fn unavailable(_: sqlx::Error) -> ClaimError {
    ClaimError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> ClaimError {
    ClaimError::InconsistentState
}
fn job_update_error(error: sqlx::Error) -> TransactionFailure<ClaimError> {
    if let sqlx::Error::Database(ref database) = error
        && database.constraint() == Some("scheduler_jobs_unique_lease_token")
    {
        ClaimError::DuplicateLeaseToken.into()
    } else {
        TransactionFailure::Storage(error)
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
fn floor_micros(duration: Duration) -> Result<i64, ClaimError> {
    i64::try_from(duration.as_micros()).map_err(|_| ClaimError::InvalidLimits)
}
fn ceil_micros(duration: Duration) -> Result<i64, ClaimError> {
    let extra = u128::from(!duration.subsec_nanos().is_multiple_of(1_000));
    i64::try_from(duration.as_micros() + extra).map_err(|_| ClaimError::InvalidLimits)
}
fn exact_micros(duration: Duration) -> Result<i64, ClaimError> {
    if !duration.subsec_nanos().is_multiple_of(1_000) {
        return Err(ClaimError::InvalidLimits);
    }
    floor_micros(duration)
}

async fn next_ready_cost(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    candidate: &PreparedHead,
    sequence: i64,
    now: DateTime<Utc>,
) -> Result<Option<JobCost>, TransactionFailure<ClaimError>> {
    let next = sqlx::query(
        "SELECT cost, state, ready_at, expires_at, cancellation_requested FROM scheduler_jobs \
         WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
         AND user_sequence > $5 ORDER BY user_sequence LIMIT 1",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(candidate.effective_user.as_str())
    .bind(sequence)
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    let Some(next) = next else { return Ok(None) };
    if next.try_get::<&str, _>("state").map_err(inconsistent)? != "pending"
        || next
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        || next
            .try_get::<DateTime<Utc>, _>("ready_at")
            .map_err(inconsistent)?
            > now
        || next
            .try_get::<DateTime<Utc>, _>("expires_at")
            .map_err(inconsistent)?
            <= now
    {
        return Ok(None);
    }
    Ok(Some(
        JobCost::new(positive_u32(next.try_get("cost").map_err(inconsistent)?)?)
            .map_err(|_| ClaimError::InconsistentState)?,
    ))
}

async fn active_position(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    position: i64,
    strict: bool,
) -> Result<Option<i64>, TransactionFailure<ClaimError>> {
    let comparison = if strict { ">" } else { ">=" };
    let sql = format!(
        "SELECT ring_position FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
         AND provider = $3 AND pending_count > 0 AND NOT held \
         AND ring_position {comparison} $4 ORDER BY ring_position LIMIT 1"
    );
    sqlx::query_scalar(&sql)
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(position)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)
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
