//! Fenced, bounded PostgreSQL ring preparation without creating a job lease.

use super::timing::ClaimTiming;
use std::num::NonZeroU16;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{
    CoordinatorId, CreditDecision, EffectiveUserId, ExecutionTiming, HandoffLimits, JobCost, JobId,
    PartitionKey, PreparedHead, QueueReadiness, RingPreparationError, RingPreparationFuture,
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
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> Result<RingPreparationOutcome, TransactionFailure<RingPreparationError>> {
        let limits =
            ClaimTiming::new(timing, handoff).ok_or(RingPreparationError::InvalidLimits)?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let partition = sqlx::query(
            "SELECT mode, coordinator_owner, coordinator_fence, coordinator_expires_at, \
             base_quantum, max_weight, max_job_cost, max_deficit, user_rate_scope, \
             ring_cursor, ring_turn FROM scheduler_partitions \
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
            tx.rollback().await.map_err(TransactionFailure::Storage)?;
            return Ok(RingPreparationOutcome::PartitionUnavailable);
        };
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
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
            // Drop only queues SQLx rollback; release the row lock before a
            // current coordinator can immediately prepare on another connection.
            tx.rollback().await.map_err(TransactionFailure::Storage)?;
            return Ok(RingPreparationOutcome::StaleCoordinator);
        }
        if !matches!(
            partition.try_get::<&str, _>("mode").map_err(inconsistent)?,
            "active" | "draining"
        ) {
            tx.rollback().await.map_err(TransactionFailure::Storage)?;
            return Ok(RingPreparationOutcome::PartitionUnavailable);
        }
        let required_end = now
            .checked_add_signed(chrono::Duration::microseconds(limits.required_us))
            .ok_or(RingPreparationError::InvalidLimits)?;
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
        let mut cursor: Option<i64> = partition.try_get("ring_cursor").map_err(inconsistent)?;
        let mut turn: i64 = partition.try_get("ring_turn").map_err(inconsistent)?;

        for _ in 0..budget.get() {
            let mut selected = active_from(&mut tx, key, cursor.unwrap_or(i64::MIN), false).await?;
            if selected.is_none() {
                selected = active_from(&mut tx, key, i64::MIN, false).await?;
                if selected.is_none() {
                    if let Some(old) = cursor {
                        clear_visit(&mut tx, key, old).await?;
                    }
                    return finish(
                        tx,
                        key,
                        owner,
                        fence,
                        None,
                        turn,
                        RingPreparationOutcome::NoActiveQueue,
                    )
                    .await;
                }
                if cursor.is_some() {
                    turn = turn
                        .checked_add(1)
                        .ok_or(RingPreparationError::InconsistentState)?;
                }
            }
            let (position, user) = selected.expect("checked above");
            if cursor.is_some_and(|old| old != position) {
                clear_visit(&mut tx, key, cursor.expect("present")).await?;
            }
            cursor = Some(position);

            // This is a provisional read. A later claim must lock and recheck
            // the scoped rate row before it can debit credit or reserve capacity.
            let rate_due = user_rate_due(&mut tx, key, scope, &user, now).await?;
            let queue = sqlx::query(
                "SELECT weight, deficit, visit_funded, pending_count, head_sequence, held \
                 FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 \
                 AND provider = $3 AND ring_position = $4 FOR UPDATE",
            )
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
            .bind(position)
            .fetch_one(&mut *tx)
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
            let head = if pending > 0 && !held && rate_due {
                let sequence = head_sequence.ok_or(RingPreparationError::InconsistentState)?;
                sqlx::query(
                    "SELECT job_id, cost, state, ready_at, expires_at, cancellation_requested \
                     FROM scheduler_jobs WHERE namespace = $1 AND tenant = $2 \
                     AND provider = $3 AND effective_user = $4 AND user_sequence = $5 \
                     FOR UPDATE",
                )
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .bind(&user)
                .bind(sequence)
                .fetch_optional(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?
                .ok_or(RingPreparationError::InconsistentState)?
                .into()
            } else {
                None
            };
            let readiness = readiness(head.as_ref(), now, required_end)?;
            let decision = credit
                .visit(config, weight, readiness)
                .map_err(|_| RingPreparationError::InconsistentState)?;
            if decision == CreditDecision::Affordable {
                let head = head.expect("affordable head exists");
                save_credit(&mut tx, key, position, credit).await?;
                return finish(
                    tx,
                    key,
                    owner,
                    fence,
                    cursor,
                    turn,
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

            credit.advance();
            save_credit(&mut tx, key, position, credit).await?;
            let next = active_from(&mut tx, key, position, true).await?;
            if let Some((next_position, _)) = next {
                cursor = Some(next_position);
            } else {
                let first = active_from(&mut tx, key, i64::MIN, false).await?;
                cursor = first.map(|(position, _)| position);
                turn = turn
                    .checked_add(1)
                    .ok_or(RingPreparationError::InconsistentState)?;
            }
        }
        finish(
            tx,
            key,
            owner,
            fence,
            cursor,
            turn,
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
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> RingPreparationFuture<'a> {
        Box::pin(retry_transaction(
            self.transaction_retry.as_ref(),
            move || self.prepare_inner(partition, owner, fence, budget, timing, handoff),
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
    now: DateTime<Utc>,
    required_end: DateTime<Utc>,
) -> Result<QueueReadiness, RingPreparationError> {
    let Some(head) = head else {
        return Ok(QueueReadiness::Blocked);
    };
    let state: &str = head.try_get("state").map_err(inconsistent)?;
    if !matches!(state, "pending" | "leased" | "retry_wait") {
        return Err(RingPreparationError::InconsistentState);
    }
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

async fn active_from(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    position: i64,
    strict: bool,
) -> Result<Option<(i64, String)>, TransactionFailure<RingPreparationError>> {
    let comparison = if strict { ">" } else { ">=" };
    let sql = format!(
        "SELECT ring_position, effective_user FROM scheduler_user_queues \
         WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
         AND pending_count > 0 AND NOT held AND ring_position {comparison} $4 \
         ORDER BY ring_position LIMIT 1"
    );
    sqlx::query_as(&sql)
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(position)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)
}

async fn clear_visit(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    position: i64,
) -> Result<(), TransactionFailure<RingPreparationError>> {
    sqlx::query(
        "UPDATE scheduler_user_queues SET visit_funded = false \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND ring_position = $4",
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

async fn persist_cursor(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    owner: &CoordinatorId,
    fence: SchedulerFence,
    cursor: Option<i64>,
    turn: i64,
) -> Result<bool, TransactionFailure<RingPreparationError>> {
    let updated = sqlx::query(
        "UPDATE scheduler_partitions SET ring_cursor = $4, ring_turn = $5 \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
                 AND coordinator_owner = $6 AND coordinator_fence = $7 \
                 AND coordinator_expires_at > clock_timestamp()",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(cursor)
    .bind(turn)
    .bind(owner.as_str())
    .bind(fence.get() as i64)
    .execute(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(updated.rows_affected() == 1)
}

async fn finish(
    mut tx: Transaction<'_, Postgres>,
    key: &PartitionKey,
    owner: &CoordinatorId,
    fence: SchedulerFence,
    cursor: Option<i64>,
    turn: i64,
    outcome: RingPreparationOutcome,
) -> Result<RingPreparationOutcome, TransactionFailure<RingPreparationError>> {
    // The lease may expire while a bounded walk holds the partition lock.
    // The final write rechecks it and rolls back all queue changes on failure.
    if !persist_cursor(&mut tx, key, owner, fence, cursor, turn).await? {
        return Ok(RingPreparationOutcome::StaleCoordinator);
    }
    tx.commit().await.map_err(TransactionFailure::Storage)?;
    Ok(outcome)
}

async fn user_rate_due(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    scope: &str,
    user: &str,
    now: DateTime<Utc>,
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
    let due: Option<Option<DateTime<Utc>>> = sqlx::query_scalar(
        "SELECT next_allowed_at FROM scheduler_user_rates WHERE scope = $1 \
         AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5",
    )
    .bind(scope)
    .bind(key.namespace.as_str())
    .bind(tenant)
    .bind(provider)
    .bind(user)
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(due.flatten().is_none_or(|next| next <= now))
}
