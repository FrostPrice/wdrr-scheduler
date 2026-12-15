//! Shared terminal recovery for expired attempts, deadlines, and cancellations.

use std::num::NonZeroU16;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    ExhaustedLeaseEvent, ExhaustedLeaseRecoveryBatch, ExhaustedLeaseRecoveryError,
    ExhaustedLeaseRecoveryFuture, ExhaustedLeaseRecoveryRepository, FailedExhaustedLease, JobId,
    OutboxEnvelope, OutboxLimits, RetryPolicy, TransitionVersion,
};

use crate::{
    outbox::delivery_id,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};

#[derive(Clone)]
pub struct PostgresExhaustedLeaseRecoveryRepository {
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

#[derive(Clone, Copy)]
enum TerminalReason {
    Exhausted(RetryPolicy),
    InsufficientWindow { policy: RetryPolicy, delay_us: i64 },
    Deadline,
    Cancellation,
}

impl TerminalReason {
    fn state(self) -> &'static str {
        match self {
            Self::Exhausted(_) | Self::InsufficientWindow { .. } => "failed",
            Self::Deadline => "expired",
            Self::Cancellation => "cancelled",
        }
    }

    fn audit_action(self) -> &'static str {
        match self {
            Self::Exhausted(_) => "exhausted_lease_failed",
            Self::InsufficientWindow { .. } => "insufficient_retry_window_failed",
            Self::Deadline => "leased_job_expired",
            Self::Cancellation => "leased_job_cancelled",
        }
    }
}

impl PostgresExhaustedLeaseRecoveryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed aborts of one terminal recovery transaction.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn recover_inner(
        &self,
        limit: NonZeroU16,
        reason: TerminalReason,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Vec<FailedExhaustedLease>, ExhaustedLeaseRecoveryError> {
        // Discovery is lock free; each row is rechecked under ordered locks.
        let rows = match reason {
            TerminalReason::Exhausted(policy) => sqlx::query(
                "SELECT namespace, tenant, provider, effective_user, job_id, lease_token \
             FROM scheduler_jobs WHERE state = 'leased' AND attempt_started_at IS NOT NULL \
             AND lease_expires_at <= statement_timestamp() AND expires_at > statement_timestamp() \
             AND NOT cancellation_requested AND previous_attempts >= $1 \
             ORDER BY lease_expires_at, job_id LIMIT $2",
            )
            .bind(
                i32::try_from(policy.max_attempts())
                    .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?,
            )
            .bind(i64::from(limit.get()))
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)?,
            TerminalReason::InsufficientWindow { policy, delay_us } => sqlx::query(
                "SELECT namespace, tenant, provider, effective_user, job_id, lease_token \
                 FROM scheduler_jobs WHERE state = 'leased' AND attempt_started_at IS NOT NULL \
                 AND lease_expires_at <= statement_timestamp() AND expires_at > statement_timestamp() \
                 AND NOT cancellation_requested AND previous_attempts > 0 \
                 AND previous_attempts < $1 \
                 AND expires_at <= statement_timestamp() + ($3::bigint * interval '1 microsecond') \
                 ORDER BY lease_expires_at, job_id LIMIT $2",
            )
            .bind(
                i32::try_from(policy.max_attempts())
                    .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?,
            )
            .bind(i64::from(limit.get()))
            .bind(delay_us)
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)?,
            TerminalReason::Deadline => sqlx::query(
                "SELECT namespace, tenant, provider, effective_user, job_id, lease_token \
                 FROM scheduler_jobs WHERE state = 'leased' \
                 AND lease_expires_at <= statement_timestamp() AND expires_at <= statement_timestamp() \
                 AND NOT cancellation_requested ORDER BY expires_at, job_id LIMIT $1",
            )
            .bind(i64::from(limit.get()))
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)?,
            TerminalReason::Cancellation => sqlx::query(
                "SELECT namespace, tenant, provider, effective_user, job_id, lease_token \
                 FROM scheduler_jobs WHERE state = 'leased' AND cancellation_requested \
                 AND lease_expires_at <= statement_timestamp() \
                 ORDER BY lease_expires_at, job_id LIMIT $1",
            )
            .bind(i64::from(limit.get()))
            .fetch_all(&self.pool)
            .await
            .map_err(unavailable)?,
        };
        let mut failed = Vec::with_capacity(rows.len());
        for row in rows {
            let candidate = Candidate {
                namespace: row.try_get("namespace").map_err(inconsistent)?,
                tenant: row.try_get("tenant").map_err(inconsistent)?,
                provider: row.try_get("provider").map_err(inconsistent)?,
                user: row.try_get("effective_user").map_err(inconsistent)?,
                job_id: row.try_get("job_id").map_err(inconsistent)?,
                token: row.try_get("lease_token").map_err(inconsistent)?,
            };
            if let Some(result) = self.fail_one(&candidate, reason, event, limits).await? {
                failed.push(result);
            }
        }
        Ok(failed)
    }

    pub(crate) async fn expire_deadline_inner(
        &self,
        limit: NonZeroU16,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Vec<FailedExhaustedLease>, ExhaustedLeaseRecoveryError> {
        self.recover_inner(limit, TerminalReason::Deadline, event, limits)
            .await
    }

    pub(crate) async fn fail_insufficient_window_inner(
        &self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay_us: i64,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Vec<FailedExhaustedLease>, ExhaustedLeaseRecoveryError> {
        self.recover_inner(
            limit,
            TerminalReason::InsufficientWindow { policy, delay_us },
            event,
            limits,
        )
        .await
    }

    pub(crate) async fn recover_cancellation_inner(
        &self,
        limit: NonZeroU16,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Vec<FailedExhaustedLease>, ExhaustedLeaseRecoveryError> {
        self.recover_inner(limit, TerminalReason::Cancellation, event, limits)
            .await
    }

    async fn fail_one(
        &self,
        c: &Candidate,
        reason: TerminalReason,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Option<FailedExhaustedLease>, ExhaustedLeaseRecoveryError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.fail_one_inner(c, reason, event, limits),
            unavailable,
        )
        .await
    }

    async fn fail_one_inner(
        &self,
        c: &Candidate,
        reason: TerminalReason,
        event: &ExhaustedLeaseEvent,
        limits: OutboxLimits,
    ) -> Result<Option<FailedExhaustedLease>, TransactionFailure<ExhaustedLeaseRecoveryError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let capacity = sqlx::query(
            "SELECT pending_count FROM scheduler_capacity WHERE singleton = true FOR UPDATE",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or(ExhaustedLeaseRecoveryError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(None);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count FROM scheduler_user_queues WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(&c.user)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else { return Ok(None) };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, lease_token, \
             lease_expires_at, expires_at, cancellation_requested, attempt_started_at, \
             previous_attempts, transition_version FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        ).bind(&c.job_id).fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        let Some(job) = job else { return Ok(None) };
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
                .try_get::<bool, _>("cancellation_requested")
                .map_err(inconsistent)?
                != matches!(reason, TerminalReason::Cancellation)
        {
            return Ok(None);
        }
        let attempts: i32 = job.try_get("previous_attempts").map_err(inconsistent)?;
        let unstarted = job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_none();
        if let TerminalReason::Exhausted(policy) = reason
            && (attempts <= 0
                || attempts
                    < i32::try_from(policy.max_attempts())
                        .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?
                || unstarted)
        {
            return Ok(None);
        }
        if let TerminalReason::InsufficientWindow { policy, .. } = reason
            && (attempts <= 0
                || attempts
                    >= i32::try_from(policy.max_attempts())
                        .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?
                || unstarted)
        {
            return Ok(None);
        }
        let sequence: i64 = job.try_get("user_sequence").map_err(inconsistent)?;
        let head: Option<i64> = queue.try_get("head_sequence").map_err(inconsistent)?;
        let queue_count: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
        if head != Some(sequence)
            || queue_count <= 0
            || partition
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i32, _>("in_flight")
                .map_err(inconsistent)?
                <= 0
            || (unstarted
                && partition
                    .try_get::<i32, _>("unstarted")
                    .map_err(inconsistent)?
                    <= 0)
            || capacity
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(ExhaustedLeaseRecoveryError::InconsistentState.into());
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let expiry: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        if job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .is_none_or(|value| value > now)
            || match reason {
                TerminalReason::Exhausted(_) => expiry <= now,
                TerminalReason::InsufficientWindow { delay_us, .. } => {
                    expiry <= now || expiry - now > chrono::Duration::microseconds(delay_us)
                }
                TerminalReason::Deadline => expiry > now,
                TerminalReason::Cancellation => false,
            }
        {
            return Ok(None);
        }
        let next_head: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(user_sequence) FROM scheduler_jobs WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4 AND user_sequence > $5 \
             AND state IN ('pending', 'leased', 'retry_wait')",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(&c.user)
        .bind(sequence)
        .fetch_one(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if (queue_count == 1) != next_head.is_none() {
            return Err(ExhaustedLeaseRecoveryError::InconsistentState.into());
        }
        let old_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let next_version = old_version
            .checked_add(1)
            .ok_or(ExhaustedLeaseRecoveryError::VersionExhausted)?;
        let version = TransitionVersion::new(
            u64::try_from(next_version)
                .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?,
        )
        .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?;
        let job_id = JobId::new(c.job_id.clone())
            .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?;
        let delivery_id = delivery_id(&c.job_id, next_version)
            .ok_or(ExhaustedLeaseRecoveryError::InconsistentState)?;
        limits
            .validate_new_event(&OutboxEnvelope {
                delivery_id: delivery_id.clone(),
                job_id: job_id.clone(),
                transition_version: version,
                event_type: event.event_type.clone(),
                payload_version: event.payload_version,
                body: event.body.clone(),
            })
            .map_err(|_| ExhaustedLeaseRecoveryError::BodyTooLarge)?;
        let update_sql = match reason {
            TerminalReason::Exhausted(_) => {
                "UPDATE scheduler_jobs SET state = $3, transition_version = $4, \
             lease_owner = NULL, lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, attempt_started_at = NULL \
             WHERE job_id = $1 AND lease_token = $2 AND state = 'leased' \
             AND attempt_started_at IS NOT NULL AND previous_attempts >= $5 \
             AND lease_expires_at <= clock_timestamp() AND expires_at > clock_timestamp() \
             AND NOT cancellation_requested"
            }
            TerminalReason::InsufficientWindow { .. } => {
                "UPDATE scheduler_jobs SET state = $3, transition_version = $4, \
             lease_owner = NULL, lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, attempt_started_at = NULL \
             WHERE job_id = $1 AND lease_token = $2 AND state = 'leased' \
             AND attempt_started_at IS NOT NULL AND previous_attempts > 0 \
             AND previous_attempts < $5 AND lease_expires_at <= clock_timestamp() \
             AND expires_at > clock_timestamp() \
             AND expires_at <= clock_timestamp() + ($6::bigint * interval '1 microsecond') \
             AND NOT cancellation_requested"
            }
            TerminalReason::Deadline => {
                "UPDATE scheduler_jobs SET state = $3, transition_version = $4, \
             lease_owner = NULL, lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, attempt_started_at = NULL \
             WHERE job_id = $1 AND lease_token = $2 AND state = 'leased' \
             AND lease_expires_at <= clock_timestamp() AND expires_at <= clock_timestamp() \
             AND NOT cancellation_requested"
            }
            TerminalReason::Cancellation => {
                "UPDATE scheduler_jobs SET state = $3, transition_version = $4, \
             lease_owner = NULL, lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, start_budget_us = NULL, \
             claim_rate_scope = NULL, claim_rate_policy_version = NULL, attempt_started_at = NULL \
             WHERE job_id = $1 AND lease_token = $2 AND state = 'leased' \
             AND lease_expires_at <= clock_timestamp() AND cancellation_requested"
            }
        };
        let mut update = sqlx::query(update_sql)
            .bind(&c.job_id)
            .bind(&c.token)
            .bind(reason.state())
            .bind(next_version);
        if let TerminalReason::Exhausted(policy) = reason {
            update = update.bind(
                i32::try_from(policy.max_attempts())
                    .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?,
            );
        }
        if let TerminalReason::InsufficientWindow { policy, delay_us } = reason {
            update = update.bind(
                i32::try_from(policy.max_attempts())
                    .map_err(|_| ExhaustedLeaseRecoveryError::InconsistentState)?,
            );
            update = update.bind(delay_us);
        }
        let changed = update
            .execute(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Ok(None);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET pending_count = pending_count - 1, head_sequence = $5, \
             deficit = CASE WHEN $5::bigint IS NULL THEN 0 ELSE deficit END, \
             visit_funded = CASE WHEN $5::bigint IS NULL THEN false ELSE visit_funded END \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND pending_count > 0",
        ).bind(&c.namespace).bind(&c.tenant).bind(&c.provider).bind(&c.user).bind(next_head)
            .execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExhaustedLeaseRecoveryError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count - 1, \
             in_flight = in_flight - 1, unstarted = unstarted - $4 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND pending_count > 0 AND in_flight > 0 AND unstarted >= $4",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(i32::from(unstarted))
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExhaustedLeaseRecoveryError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = pending_count - 1 \
             WHERE singleton = true AND pending_count > 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExhaustedLeaseRecoveryError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, \
             payload_version, body) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(delivery_id.as_str())
        .bind(&c.job_id)
        .bind(next_version)
        .bind(event.event_type.as_str())
        .bind(i32::from(event.payload_version.get()))
        .bind(&event.body)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action) \
             VALUES ($1, $2, $3, $4, 'lease_reaper', $5)",
        )
        .bind(&c.namespace)
        .bind(&c.tenant)
        .bind(&c.provider)
        .bind(&c.job_id)
        .bind(reason.audit_action())
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if matches!(
            reason,
            TerminalReason::Exhausted(_) | TerminalReason::InsufficientWindow { .. }
        ) && expiry <= after
        {
            return Ok(None);
        }
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(Some(FailedExhaustedLease {
            job_id,
            delivery_id,
            transition_version: version,
        }))
    }
}

impl ExhaustedLeaseRecoveryRepository for PostgresExhaustedLeaseRecoveryRepository {
    fn fail_exhausted<'a>(
        &'a self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        event: &'a ExhaustedLeaseEvent,
        outbox_limits: OutboxLimits,
    ) -> ExhaustedLeaseRecoveryFuture<'a> {
        Box::pin(async move {
            self.recover_inner(
                limit,
                TerminalReason::Exhausted(policy),
                event,
                outbox_limits,
            )
            .await
            .map(|failed| ExhaustedLeaseRecoveryBatch { failed })
        })
    }
}

fn unavailable(_: sqlx::Error) -> ExhaustedLeaseRecoveryError {
    ExhaustedLeaseRecoveryError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> ExhaustedLeaseRecoveryError {
    ExhaustedLeaseRecoveryError::InconsistentState
}
