//! Fenced, bounded PostgreSQL ring preparation without creating a job lease.

use super::cursor::Cursor;
use std::num::NonZeroU16;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{
    ClaimTiming, CoordinatorId, CreditDecision, EffectiveUserId, JobCost, JobId, PartitionKey,
    PreparedHead, QueueReadiness, RingPreparationError, RingPreparationFuture,
    RingPreparationOutcome, RingPreparationRepository, SchedulerFence, WdrConfig, WdrCredit,
    Weight,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresRingPreparationRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresRingPreparationRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry known-aborted visits from durable state with the original fence/budget.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn prepare_inner(
        &self,
        key: &PartitionKey,
        owner: &CoordinatorId,
        fence: SchedulerFence,
        budget: NonZeroU16,
        timing: ClaimTiming,
    ) -> Result<RingPreparationOutcome, TransactionFailure<RingPreparationError>> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::prepare_locked(&mut tx, key, owner, fence, budget, timing).await;
        match &result {
            Ok(
                RingPreparationOutcome::Candidate(_)
                | RingPreparationOutcome::Continue
                | RingPreparationOutcome::NoActiveQueue,
            ) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                // Drop only queues rollback. Release all locks and discard
                // any earlier visits before another dispatch or a retry.
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn prepare_locked(
        tx: &mut Transaction<'_, Postgres>,
        key: &PartitionKey,
        owner: &CoordinatorId,
        fence: SchedulerFence,
        budget: NonZeroU16,
        timing: ClaimTiming,
    ) -> Result<RingPreparationOutcome, TransactionFailure<RingPreparationError>> {
        let partition = sqlx::query(
            "SELECT mode, coordinator_owner, coordinator_fence, coordinator_expires_at, \
             base_quantum, max_weight, max_job_cost, max_deficit, user_rate_scope, \
             ring_cursor, ring_turn, ring_turn_end FROM scheduler_partitions \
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
            return Ok(RingPreparationOutcome::PartitionUnavailable);
        };
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let expires_at: Option<DateTime<Utc>> = partition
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
            || expires_at.is_none_or(|expiry| expiry <= now)
        {
            return Ok(RingPreparationOutcome::StaleCoordinator);
        }
        if !matches!(
            partition.try_get::<&str, _>("mode").map_err(inconsistent)?,
            "active" | "draining"
        ) {
            return Ok(RingPreparationOutcome::PartitionUnavailable);
        }
        let config = WdrConfig::new(
            positive_u32(partition.try_get("base_quantum").map_err(inconsistent)?)?,
            positive_u32(partition.try_get("max_weight").map_err(inconsistent)?)?,
            positive_u32(partition.try_get("max_job_cost").map_err(inconsistent)?)?,
            positive_u64(partition.try_get("max_deficit").map_err(inconsistent)?)?,
        )
        .map_err(|_| RingPreparationError::InconsistentState)?;
        let scope: &str = partition.try_get("user_rate_scope").map_err(inconsistent)?;
        if !matches!(scope, "provider" | "tenant" | "namespace") {
            return Err(RingPreparationError::InconsistentState.into());
        }
        let mut cursor = Cursor::read(&partition).map_err(inconsistent)?;
        let old = cursor.position;
        let mut selected = cursor
            .seek(tx, key, false, RingPreparationError::InconsistentState)
            .await?;
        if let Some(position) = old
            && old != cursor.position
        {
            clear_visit(tx, key, position).await?;
        }
        let mut first = cursor.position;
        let mut lowest = first;
        let mut lap_end = cursor.end;
        let mut needs_credit = false;
        for _ in 0..budget.get() {
            let Some((position, user)) = selected else {
                return persist_visit(
                    tx,
                    key,
                    owner,
                    fence,
                    cursor,
                    RingPreparationOutcome::NoActiveQueue,
                )
                .await;
            };
            lowest = lowest.min(Some(position));
            let queue = sqlx::query(
                "SELECT weight, deficit, visit_funded, pending_count, head_sequence, held,
                    EXISTS (SELECT FROM scheduler_jobs j
                            WHERE j.namespace=q.namespace AND j.tenant=q.tenant
                            AND j.provider=q.provider AND j.effective_user=q.effective_user
                            AND j.state='leased') AS fifo_leased
                 FROM scheduler_user_queues q WHERE namespace = $1 AND tenant = $2
                 AND provider = $3 AND ring_position = $4 FOR UPDATE",
            )
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
            .bind(position)
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            let weight = Weight::new(positive_u32(
                queue.try_get("weight").map_err(inconsistent)?,
            )?)
            .map_err(|_| RingPreparationError::InconsistentState)?;
            let mut credit = WdrCredit::restore(
                positive_u64_or_zero(queue.try_get("deficit").map_err(inconsistent)?)?,
                queue.try_get("visit_funded").map_err(inconsistent)?,
                config,
            )
            .map_err(|_| RingPreparationError::InconsistentState)?;
            let pending: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
            let held: bool = queue.try_get("held").map_err(inconsistent)?;
            let head_sequence: Option<i64> =
                queue.try_get("head_sequence").map_err(inconsistent)?;
            let head = if pending > 0 && !held {
                let sequence = head_sequence.ok_or(RingPreparationError::InconsistentState)?;
                // A renewal may hold a job lock even after a retry. Check for
                // a closed slot after waiting on the queue. A blocked FIFO
                // still needs a sequence check, but no job lock or credit.
                let leased: bool = queue.try_get("fifo_leased").map_err(inconsistent)?;
                let blocked = leased || !user_rate_due(tx, key, scope, &user, None).await?;
                let lookup = if blocked {
                    "SELECT user_sequence FROM scheduler_jobs
                     WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4
                       AND state IN ('pending', 'leased', 'retry_wait')
                     ORDER BY user_sequence LIMIT 1"
                } else {
                    // Sample the clock only after the materialized head is locked.
                    "WITH head AS MATERIALIZED (
                         SELECT user_sequence, job_id, cost, state, ready_at, expires_at, cancellation_requested
                         FROM scheduler_jobs WHERE namespace = $1 AND tenant = $2
                         AND provider = $3 AND effective_user = $4
                         AND state IN ('pending', 'leased', 'retry_wait')
                         ORDER BY user_sequence LIMIT 1 FOR UPDATE
                     ) SELECT head.*, clock_timestamp() AS observed_at FROM head"
                };
                let job = sqlx::query(lookup)
                    .bind(key.namespace.as_str())
                    .bind(key.tenant.as_str())
                    .bind(key.provider.as_str())
                    .bind(&user)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(TransactionFailure::Storage)?
                    .ok_or(RingPreparationError::InconsistentState)?;
                if job
                    .try_get::<i64, _>("user_sequence")
                    .map_err(inconsistent)?
                    != sequence
                {
                    return Err(RingPreparationError::InconsistentState.into());
                }
                (!blocked).then_some(job)
            } else {
                None
            };
            // A peer may have taken the slot while this retry became
            // ready behind a lock. Read a fresh snapshot after the clock
            // sample, without taking a rate lock out of order. Claim still
            // locks and rechecks the rate before reserving capacity.
            let mut readiness = readiness(head.as_ref(), timing)?;
            if let (Some(job), QueueReadiness::Ready(_)) = (&head, readiness)
                && !user_rate_due(
                    tx,
                    key,
                    scope,
                    &user,
                    Some(job.try_get("observed_at").map_err(inconsistent)?),
                )
                .await?
            {
                readiness = QueueReadiness::Blocked;
            }
            let before = credit;
            let decision = credit
                .visit(config, weight, readiness)
                .map_err(|_| RingPreparationError::InconsistentState)?;
            if decision != CreditDecision::Affordable {
                credit.advance();
            }
            if before != credit {
                save_credit(tx, key, position, credit).await?;
            }
            if decision == CreditDecision::Affordable {
                let head = head.expect("affordable head exists");
                return persist_visit(
                    tx,
                    key,
                    owner,
                    fence,
                    cursor,
                    RingPreparationOutcome::Candidate(PreparedHead {
                        effective_user: EffectiveUserId::new(user)
                            .map_err(|_| RingPreparationError::InconsistentState)?,
                        job_id: JobId::new(
                            head.try_get::<String, _>("job_id").map_err(inconsistent)?,
                        )
                        .map_err(|_| RingPreparationError::InconsistentState)?,
                    }),
                )
                .await;
            }

            needs_credit |= decision == CreditDecision::NeedsCredit;
            selected = cursor
                .seek(tx, key, true, RingPreparationError::InconsistentState)
                .await?;
            // Do not spin on a fully blocked lap. Persist the next position
            // so a new transaction can observe changes.
            if cursor.position == first {
                if !needs_credit {
                    if cursor.end <= lap_end {
                        break;
                    }
                    // Wrap admitted a new tail. The old span is all blocked,
                    // so resume at the first unseen position without rescanning.
                    // The next wrap reaches the lowest position we already
                    // visited, even when this walk began mid-turn.
                    first = lowest;
                    cursor.position = lap_end;
                    selected = cursor
                        .seek(tx, key, true, RingPreparationError::InconsistentState)
                        .await?;
                }
                lap_end = cursor.end;
                needs_credit = false;
            }
        }
        persist_visit(
            tx,
            key,
            owner,
            fence,
            cursor,
            RingPreparationOutcome::Continue,
        )
        .await
    }
}

impl RingPreparationRepository for PostgresRingPreparationRepository {
    fn prepare<'a>(
        &'a self,
        partition: &'a PartitionKey,
        owner: &'a CoordinatorId,
        fence: SchedulerFence,
        budget: NonZeroU16,
        timing: ClaimTiming,
    ) -> RingPreparationFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || self.prepare_inner(partition, owner, fence, budget, timing),
            unavailable,
        ))
    }
}

fn unavailable(_: sqlx::Error) -> RingPreparationError {
    RingPreparationError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> RingPreparationError {
    RingPreparationError::InconsistentState
}
fn positive_u32(value: i32) -> Result<u32, RingPreparationError> {
    u32::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(RingPreparationError::InconsistentState)
}
fn positive_u64(value: i64) -> Result<u64, RingPreparationError> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(RingPreparationError::InconsistentState)
}
fn positive_u64_or_zero(value: i64) -> Result<u64, RingPreparationError> {
    u64::try_from(value).map_err(|_| RingPreparationError::InconsistentState)
}

fn readiness(
    head: Option<&PgRow>,
    timing: ClaimTiming,
) -> Result<QueueReadiness, RingPreparationError> {
    let Some(head) = head else {
        return Ok(QueueReadiness::Blocked);
    };
    let state: &str = head.try_get("state").map_err(inconsistent)?;
    if !matches!(state, "pending" | "leased" | "retry_wait") {
        return Err(RingPreparationError::InconsistentState);
    }
    let now: DateTime<Utc> = head.try_get("observed_at").map_err(inconsistent)?;
    let required_end = now
        .checked_add_signed(chrono::Duration::microseconds(timing.required_us()))
        .ok_or(RingPreparationError::InvalidLimits)?;
    if !matches!(state, "pending" | "retry_wait")
        || head
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        || head
            .try_get::<DateTime<Utc>, _>("ready_at")
            .map_err(inconsistent)?
            > now
        || head
            .try_get::<DateTime<Utc>, _>("expires_at")
            .map_err(inconsistent)?
            <= required_end
    {
        return Ok(QueueReadiness::Blocked);
    }
    let cost = JobCost::new(positive_u32(head.try_get("cost").map_err(inconsistent)?)?)
        .map_err(|_| RingPreparationError::InconsistentState)?;
    Ok(QueueReadiness::Ready(cost))
}

async fn clear_visit(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    position: i64,
) -> Result<(), TransactionFailure<RingPreparationError>> {
    sqlx::query(
        "UPDATE scheduler_user_queues SET visit_funded = false \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND ring_position = $4 AND visit_funded",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(position)
    .execute(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(())
}

async fn save_credit(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    position: i64,
    credit: WdrCredit,
) -> Result<(), TransactionFailure<RingPreparationError>> {
    sqlx::query(
        "UPDATE scheduler_user_queues SET deficit = $5, visit_funded = $6 \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND ring_position = $4",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(position)
    .bind(i64::try_from(credit.deficit()).map_err(|_| RingPreparationError::InconsistentState)?)
    .bind(credit.funded_visit())
    .execute(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(())
}

async fn persist_visit(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    owner: &CoordinatorId,
    fence: SchedulerFence,
    cursor: Cursor,
    outcome: RingPreparationOutcome,
) -> Result<RingPreparationOutcome, TransactionFailure<RingPreparationError>> {
    // The lease may expire while a bounded walk holds the partition lock.
    // The final write rechecks it and rolls back all queue changes on failure.
    if !cursor.persist(tx, key, owner, fence).await? {
        return Ok(RingPreparationOutcome::StaleCoordinator);
    }
    Ok(outcome)
}

async fn user_rate_due(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    scope: &str,
    user: &str,
    observed_at: Option<DateTime<Utc>>,
) -> Result<bool, TransactionFailure<RingPreparationError>> {
    let tenant = if scope == "namespace" {
        ""
    } else {
        key.tenant.as_str()
    };
    let provider = if scope == "provider" {
        key.provider.as_str()
    } else {
        ""
    };
    let due: Option<bool> = sqlx::query_scalar(
        "SELECT next_allowed_at IS NULL OR next_allowed_at <= COALESCE($6, clock_timestamp()) \
         FROM scheduler_user_rates WHERE scope = $1 \
         AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5",
    )
    .bind(scope)
    .bind(key.namespace.as_str())
    .bind(tenant)
    .bind(provider)
    .bind(user)
    .bind(observed_at)
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(due.unwrap_or(true))
}
