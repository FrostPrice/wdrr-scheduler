//! Fenced terminal completion with atomic FIFO and outbox transition.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    DeliveryId, FailureCompletionError, FailureCompletionFuture, FailureCompletionOutcome,
    FailureCompletionRepository, FailureEvent, OutboxEnvelope, OutboxLimits, StartedAttempt,
    StartedCancellationError, StartedCancellationFuture, StartedCancellationOutcome,
    StartedCancellationRepository, SuccessCompletionError, SuccessCompletionFuture,
    SuccessCompletionOutcome, SuccessCompletionRepository, SuccessEvent, TransitionVersion,
};

use crate::{
    outbox_delivery::delivery_id,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum TerminalState {
    Succeeded,
    Failed,
    Cancelled,
}

impl TerminalState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn audit_action(self) -> &'static str {
        match self {
            Self::Succeeded => "job_succeeded",
            Self::Failed => "job_failed",
            Self::Cancelled => "worker_cancellation_acknowledged",
        }
    }
}

#[derive(Clone)]
pub struct PostgresTerminalCompletionRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresTerminalCompletionRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed-aborted terminal transitions with original attempt/event inputs.
    /// This never replays the handler or resolves unknown commit results automatically.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn complete_with_retry(
        &self,
        attempt: &StartedAttempt,
        event: &SuccessEvent,
        limits: OutboxLimits,
        terminal: TerminalState,
    ) -> Result<SuccessCompletionOutcome, SuccessCompletionError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.complete_inner(attempt, event, limits, terminal),
            unavailable,
        )
        .await
    }

    async fn complete_inner(
        &self,
        attempt: &StartedAttempt,
        event: &SuccessEvent,
        limits: OutboxLimits,
        terminal: TerminalState,
    ) -> Result<SuccessCompletionOutcome, TransactionFailure<SuccessCompletionError>> {
        let claim = attempt.claim();
        let key = &claim.job.partition;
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
        .ok_or(SuccessCompletionError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT pending_count, in_flight FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(SuccessCompletionOutcome::StaleLease);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND effective_user = $4 FOR UPDATE",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(SuccessCompletionOutcome::StaleLease);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, \
             lease_owner, lease_token, lease_expires_at, expires_at, \
             cancellation_requested, attempt_started_at, previous_attempts, transition_version \
             FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(claim.job.id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(SuccessCompletionOutcome::StaleLease);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != key.namespace.as_str()
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != key.tenant.as_str()
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != key.provider.as_str()
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != claim.job.effective_user.as_str()
        {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        let state: &str = job.try_get("state").map_err(inconsistent)?;
        if state == terminal.as_str() {
            let version =
                transition_version(job.try_get("transition_version").map_err(inconsistent)?)?;
            let stored: Option<String> = sqlx::query_scalar(
                "SELECT delivery_id FROM scheduler_outbox WHERE job_id = $1 AND transition_version = $2",
            )
            .bind(claim.job.id.as_str())
            .bind(i64::try_from(version.get()).map_err(|_| SuccessCompletionError::InconsistentState)?)
            .fetch_optional(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            let delivery_id =
                DeliveryId::new(stored.ok_or(SuccessCompletionError::InconsistentState)?)
                    .map_err(|_| SuccessCompletionError::InconsistentState)?;
            return Ok(SuccessCompletionOutcome::AlreadyCompleted {
                delivery_id,
                transition_version: version,
            });
        }
        if state != "leased"
            || job
                .try_get::<Option<&str>, _>("lease_owner")
                .map_err(inconsistent)?
                != Some(claim.worker.as_str())
            || job
                .try_get::<Option<&str>, _>("lease_token")
                .map_err(inconsistent)?
                != Some(claim.lease_token.as_str())
        {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("attempt_started_at")
            .map_err(inconsistent)?
            .is_none()
        {
            return Ok(SuccessCompletionOutcome::NotStarted);
        }
        if job
            .try_get::<i32, _>("previous_attempts")
            .map_err(inconsistent)?
            != i32::try_from(attempt.attempt_number().get())
                .map_err(|_| SuccessCompletionError::InconsistentState)?
        {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        let head: Option<i64> = queue.try_get("head_sequence").map_err(inconsistent)?;
        let sequence: i64 = job.try_get("user_sequence").map_err(inconsistent)?;
        if head != Some(sequence)
            || queue
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || partition
                .try_get::<i32, _>("in_flight")
                .map_err(inconsistent)?
                <= 0
            || capacity
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(SuccessCompletionError::InconsistentState.into());
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let cancellation_requested = job
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?;
        if terminal == TerminalState::Cancelled && !cancellation_requested {
            return Ok(SuccessCompletionOutcome::CancellationRequested);
        }
        if terminal == TerminalState::Failed && cancellation_requested {
            return Ok(SuccessCompletionOutcome::CancellationRequested);
        }
        if terminal != TerminalState::Cancelled
            && job
                .try_get::<DateTime<Utc>, _>("expires_at")
                .map_err(inconsistent)?
                <= now
        {
            return Ok(SuccessCompletionOutcome::BusinessDeadlineElapsed);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .is_none_or(|expiry| expiry <= now)
        {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        let old_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let next_version = old_version
            .checked_add(1)
            .ok_or(SuccessCompletionError::VersionExhausted)?;
        let version = transition_version(next_version)?;
        let delivery_id = delivery_id(claim.job.id.as_str(), next_version)
            .ok_or(SuccessCompletionError::InconsistentState)?;
        let envelope = OutboxEnvelope {
            delivery_id: delivery_id.clone(),
            job_id: claim.job.id.clone(),
            transition_version: version,
            event_type: event.event_type.clone(),
            payload_version: event.payload_version,
            body: event.body.clone(),
        };
        limits
            .validate_new_event(&envelope)
            .map_err(|_| SuccessCompletionError::BodyTooLarge)?;
        // Once the current head becomes terminal, the next active sequence is
        // the only possible FIFO successor. Admission uses the same queue lock.
        let next_head: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(user_sequence) FROM scheduler_jobs WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND user_sequence > $5 AND state IN ('pending', 'leased', 'retry_wait')",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .bind(sequence)
        .fetch_one(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let queue_count: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
        if (queue_count == 1) != next_head.is_none() {
            return Err(SuccessCompletionError::InconsistentState.into());
        }
        let updated = sqlx::query(
            "UPDATE scheduler_jobs SET state = $5, lease_owner = NULL, \
             lease_token = NULL, claimed_at = NULL, lease_expires_at = NULL, \
             handoff_expires_at = NULL, max_lease_expires_at = NULL, \
             start_budget_us = NULL, claim_rate_scope = NULL, \
             claim_rate_policy_version = NULL, attempt_started_at = NULL, \
             transition_version = $4, cancellation_requested = CASE WHEN $5 = 'succeeded' \
             THEN false ELSE cancellation_requested END \
             WHERE job_id = $1 AND state = 'leased' \
             AND lease_token = $2 AND lease_owner = $3 \
             AND attempt_started_at IS NOT NULL \
             AND (($5 = 'cancelled' AND cancellation_requested) OR $5 = 'succeeded' \
             OR ($5 = 'failed' AND NOT cancellation_requested)) \
             AND lease_expires_at > clock_timestamp() \
             AND ($5 = 'cancelled' OR expires_at > clock_timestamp())",
        )
        .bind(claim.job.id.as_str())
        .bind(claim.lease_token.as_str())
        .bind(claim.worker.as_str())
        .bind(next_version)
        .bind(terminal.as_str())
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        let updated = sqlx::query(
            "UPDATE scheduler_user_queues SET pending_count = pending_count - 1, \
             head_sequence = $5, deficit = CASE WHEN $5::bigint IS NULL THEN 0 ELSE deficit END, \
             visit_funded = CASE WHEN $5::bigint IS NULL THEN false ELSE visit_funded END \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND pending_count > 0",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.effective_user.as_str())
        .bind(next_head)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(SuccessCompletionError::InconsistentState.into());
        }
        let updated = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count - 1, \
             in_flight = in_flight - 1 WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND pending_count > 0 AND in_flight > 0",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(SuccessCompletionError::InconsistentState.into());
        }
        let updated = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = pending_count - 1 \
             WHERE singleton = true AND pending_count > 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(SuccessCompletionError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, \
             event_type, payload_version, body) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(delivery_id.as_str())
        .bind(claim.job.id.as_str())
        .bind(next_version)
        .bind(event.event_type.as_str())
        .bind(i32::from(event.payload_version.get()))
        .bind(&event.body)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(claim.job.id.as_str())
        .bind(claim.worker.as_str())
        .bind(terminal.audit_action())
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if terminal != TerminalState::Cancelled
            && job
                .try_get::<DateTime<Utc>, _>("expires_at")
                .map_err(inconsistent)?
                <= after
        {
            return Ok(SuccessCompletionOutcome::BusinessDeadlineElapsed);
        }
        if job
            .try_get::<Option<DateTime<Utc>>, _>("lease_expires_at")
            .map_err(inconsistent)?
            .is_none_or(|expiry| expiry <= after)
        {
            return Ok(SuccessCompletionOutcome::StaleLease);
        }
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(SuccessCompletionOutcome::Completed {
            delivery_id,
            transition_version: version,
        })
    }
}

impl StartedCancellationRepository for PostgresTerminalCompletionRepository {
    fn acknowledge<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a wdrr_scheduler_core::CancellationEvent,
        limits: OutboxLimits,
    ) -> StartedCancellationFuture<'a> {
        Box::pin(async move {
            self.complete_with_retry(attempt, event, limits, TerminalState::Cancelled)
                .await
                .map(started_cancellation_outcome)
                .map_err(started_cancellation_error)
        })
    }
}

fn started_cancellation_outcome(value: SuccessCompletionOutcome) -> StartedCancellationOutcome {
    match value {
        SuccessCompletionOutcome::Completed {
            delivery_id,
            transition_version,
        } => StartedCancellationOutcome::Cancelled {
            delivery_id,
            transition_version,
        },
        SuccessCompletionOutcome::AlreadyCompleted {
            delivery_id,
            transition_version,
        } => StartedCancellationOutcome::AlreadyCancelled {
            delivery_id,
            transition_version,
        },
        SuccessCompletionOutcome::CancellationRequested => StartedCancellationOutcome::NotRequested,
        SuccessCompletionOutcome::NotStarted => StartedCancellationOutcome::NotStarted,
        SuccessCompletionOutcome::StaleLease
        | SuccessCompletionOutcome::BusinessDeadlineElapsed => {
            StartedCancellationOutcome::StaleLease
        }
    }
}

fn started_cancellation_error(value: SuccessCompletionError) -> StartedCancellationError {
    match value {
        SuccessCompletionError::BodyTooLarge => StartedCancellationError::BodyTooLarge,
        SuccessCompletionError::VersionExhausted => StartedCancellationError::VersionExhausted,
        SuccessCompletionError::InconsistentState => StartedCancellationError::InconsistentState,
        SuccessCompletionError::Unavailable => StartedCancellationError::Unavailable,
    }
}

impl SuccessCompletionRepository for PostgresTerminalCompletionRepository {
    fn complete_success<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a SuccessEvent,
        limits: OutboxLimits,
    ) -> SuccessCompletionFuture<'a> {
        Box::pin(self.complete_with_retry(attempt, event, limits, TerminalState::Succeeded))
    }
}

impl FailureCompletionRepository for PostgresTerminalCompletionRepository {
    fn complete_failure<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a FailureEvent,
        limits: OutboxLimits,
    ) -> FailureCompletionFuture<'a> {
        Box::pin(async move {
            self.complete_with_retry(attempt, event, limits, TerminalState::Failed)
                .await
                .map(failure_outcome)
                .map_err(failure_error)
        })
    }
}

fn failure_outcome(value: SuccessCompletionOutcome) -> FailureCompletionOutcome {
    match value {
        SuccessCompletionOutcome::Completed {
            delivery_id,
            transition_version,
        } => FailureCompletionOutcome::Completed {
            delivery_id,
            transition_version,
        },
        SuccessCompletionOutcome::AlreadyCompleted {
            delivery_id,
            transition_version,
        } => FailureCompletionOutcome::AlreadyCompleted {
            delivery_id,
            transition_version,
        },
        SuccessCompletionOutcome::StaleLease => FailureCompletionOutcome::StaleLease,
        SuccessCompletionOutcome::NotStarted => FailureCompletionOutcome::NotStarted,
        SuccessCompletionOutcome::CancellationRequested => {
            FailureCompletionOutcome::CancellationRequested
        }
        SuccessCompletionOutcome::BusinessDeadlineElapsed => {
            FailureCompletionOutcome::BusinessDeadlineElapsed
        }
    }
}

fn failure_error(value: SuccessCompletionError) -> FailureCompletionError {
    match value {
        SuccessCompletionError::BodyTooLarge => FailureCompletionError::BodyTooLarge,
        SuccessCompletionError::VersionExhausted => FailureCompletionError::VersionExhausted,
        SuccessCompletionError::InconsistentState => FailureCompletionError::InconsistentState,
        SuccessCompletionError::Unavailable => FailureCompletionError::Unavailable,
    }
}

fn transition_version(value: i64) -> Result<TransitionVersion, SuccessCompletionError> {
    u64::try_from(value)
        .ok()
        .and_then(|value| TransitionVersion::new(value).ok())
        .ok_or(SuccessCompletionError::InconsistentState)
}

fn unavailable(_: sqlx::Error) -> SuccessCompletionError {
    SuccessCompletionError::Unavailable
}

fn inconsistent(_: sqlx::Error) -> SuccessCompletionError {
    SuccessCompletionError::InconsistentState
}
