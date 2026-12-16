//! Idempotent application cancellation with a leased-job request boundary.

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    CancellationCommand, CancellationError, CancellationEvent, CancellationFuture,
    CancellationOutcome, CancellationRepository, DeliveryId, JobInspectionScope, OutboxEnvelope,
    OutboxLimits, ScopedCancellationCommand, ScopedCancellationRepository, TransitionVersion,
};

use crate::{
    outbox::delivery_id,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};

#[derive(Clone)]
pub struct PostgresCancellationRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresCancellationRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed transaction aborts using an application-owned policy.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn cancel_with_retry(
        &self,
        command: &CancellationCommand,
        event: &CancellationEvent,
        limits: OutboxLimits,
        scope: Option<&JobInspectionScope>,
    ) -> Result<CancellationOutcome, CancellationError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.cancel_inner(command, event, limits, scope),
            unavailable,
        )
        .await
    }

    async fn cancel_inner(
        &self,
        command: &CancellationCommand,
        event: &CancellationEvent,
        limits: OutboxLimits,
        scope: Option<&JobInspectionScope>,
    ) -> Result<CancellationOutcome, TransactionFailure<CancellationError>> {
        // Identity discovery takes no job lock; the locked row is revalidated.
        let identity = if let Some(scope) = scope {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5")
                .bind(command.job_id.as_str()).bind(scope.partition.namespace.as_str()).bind(scope.partition.tenant.as_str()).bind(scope.partition.provider.as_str()).bind(scope.effective_user.as_str())
                .fetch_optional(&self.pool).await.map_err(TransactionFailure::Storage)?
        } else {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1")
                .bind(command.job_id.as_str()).fetch_optional(&self.pool).await.map_err(TransactionFailure::Storage)?
        };
        let Some(identity) = identity else {
            return Ok(CancellationOutcome::NotFound);
        };
        let namespace: String = identity.try_get("namespace").map_err(inconsistent)?;
        let tenant: String = identity.try_get("tenant").map_err(inconsistent)?;
        let provider: String = identity.try_get("provider").map_err(inconsistent)?;
        let user: String = identity.try_get("effective_user").map_err(inconsistent)?;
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
        .ok_or(CancellationError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(&namespace)
        .bind(&tenant)
        .bind(&provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return if scope.is_some() {
                Ok(CancellationOutcome::NotFound)
            } else {
                Err(CancellationError::InconsistentState.into())
            };
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user)
            .fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return if scope.is_some() {
                Ok(CancellationOutcome::NotFound)
            } else {
                Err(CancellationError::InconsistentState.into())
            };
        };
        let predicate = if scope.is_some() {
            " AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5"
        } else {
            ""
        };
        let sql = format!(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, cancellation_requested, attempt_started_at, transition_version FROM scheduler_jobs WHERE job_id = $1{predicate} FOR UPDATE"
        );
        let query = sqlx::query(&sql).bind(command.job_id.as_str());
        let query = if scope.is_some() {
            query
                .bind(&namespace)
                .bind(&tenant)
                .bind(&provider)
                .bind(&user)
        } else {
            query
        };
        let job = query
            .fetch_optional(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(CancellationOutcome::NotFound);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != namespace
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != tenant
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != provider
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != user
        {
            return Err(CancellationError::InconsistentState.into());
        }
        let state: &str = job.try_get("state").map_err(inconsistent)?;
        if state == "cancelled" {
            let stored_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
            let version = transition_version(stored_version)?;
            let stored: Option<String> = sqlx::query_scalar(
                "SELECT delivery_id FROM scheduler_outbox WHERE job_id = $1 AND transition_version = $2",
            ).bind(command.job_id.as_str()).bind(stored_version)
                .fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?;
            let delivery_id = DeliveryId::new(stored.ok_or(CancellationError::InconsistentState)?)
                .map_err(|_| CancellationError::InconsistentState)?;
            return Ok(CancellationOutcome::AlreadyCancelled {
                delivery_id,
                transition_version: version,
            });
        }
        if !matches!(state, "pending" | "retry_wait" | "leased") {
            return Ok(CancellationOutcome::AlreadyTerminal);
        }
        // A leased job without an attempt marker cannot have reached the
        // provider. The job lock serializes this decision with attempt start.
        let unstarted_lease = state == "leased"
            && job
                .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("attempt_started_at")
                .map_err(inconsistent)?
                .is_none();
        if state == "leased" && !unstarted_lease {
            if job
                .try_get::<bool, _>("cancellation_requested")
                .map_err(inconsistent)?
            {
                return Ok(CancellationOutcome::AlreadyRequested);
            }
            let changed = sqlx::query(
                "UPDATE scheduler_jobs SET cancellation_requested = true WHERE job_id = $1 \
                 AND state = 'leased' AND NOT cancellation_requested",
            )
            .bind(command.job_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            if changed.rows_affected() != 1 {
                return Err(CancellationError::InconsistentState.into());
            }
            insert_audit(
                &mut tx,
                &namespace,
                &tenant,
                &provider,
                command,
                "cancellation_requested",
            )
            .await?;
            tx.commit().await.map_err(TransactionFailure::Storage)?;
            return Ok(CancellationOutcome::Requested);
        }
        let queue_count: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
        if queue_count <= 0
            || partition
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || capacity
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(CancellationError::InconsistentState.into());
        }
        if unstarted_lease
            && (partition
                .try_get::<i32, _>("in_flight")
                .map_err(inconsistent)?
                <= 0
                || partition
                    .try_get::<i32, _>("unstarted")
                    .map_err(inconsistent)?
                    <= 0)
        {
            return Err(CancellationError::InconsistentState.into());
        }
        let sequence: i64 = job.try_get("user_sequence").map_err(inconsistent)?;
        let head: Option<i64> = queue.try_get("head_sequence").map_err(inconsistent)?;
        let next_head = if head == Some(sequence) {
            let next: Option<i64> = sqlx::query_scalar(
                "SELECT MIN(user_sequence) FROM scheduler_jobs WHERE namespace = $1 \
                 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
                 AND user_sequence > $5 AND state IN ('pending', 'leased', 'retry_wait')",
            )
            .bind(&namespace)
            .bind(&tenant)
            .bind(&provider)
            .bind(&user)
            .bind(sequence)
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            if (queue_count == 1) != next.is_none() {
                return Err(CancellationError::InconsistentState.into());
            }
            next
        } else if head.is_some_and(|value| value < sequence) && queue_count > 1 {
            head
        } else {
            return Err(CancellationError::InconsistentState.into());
        };
        let old_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let next_version = old_version
            .checked_add(1)
            .ok_or(CancellationError::VersionExhausted)?;
        let version = transition_version(next_version)?;
        let delivery_id = delivery_id(command.job_id.as_str(), next_version)
            .ok_or(CancellationError::InconsistentState)?;
        limits
            .validate_new_event(&OutboxEnvelope {
                delivery_id: delivery_id.clone(),
                job_id: command.job_id.clone(),
                transition_version: version,
                event_type: event.event_type.clone(),
                payload_version: event.payload_version,
                body: event.body.clone(),
            })
            .map_err(|_| CancellationError::BodyTooLarge)?;
        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'cancelled', transition_version = $2, handoff_displaced = false, \
             lease_owner = NULL, lease_token = NULL, claimed_at = NULL, \
             lease_expires_at = NULL, handoff_expires_at = NULL, max_lease_expires_at = NULL, \
             start_budget_us = NULL, claim_rate_scope = NULL, claim_rate_policy_version = NULL \
             WHERE job_id = $1 AND (state IN ('pending', 'retry_wait') \
             OR (state = 'leased' AND attempt_started_at IS NULL))",
        )
        .bind(command.job_id.as_str())
        .bind(next_version)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CancellationError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET pending_count = pending_count - 1, head_sequence = $5, \
             deficit = CASE WHEN $5::bigint IS NULL THEN 0 ELSE deficit END, \
             visit_funded = CASE WHEN $5::bigint IS NULL THEN false ELSE visit_funded END \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND pending_count > 0",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user).bind(next_head)
            .execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CancellationError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count - 1, \
             in_flight = in_flight - $4, unstarted = unstarted - $4 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND pending_count > 0 AND in_flight >= $4 AND unstarted >= $4",
        )
        .bind(&namespace)
        .bind(&tenant)
        .bind(&provider)
        .bind(i32::from(unstarted_lease))
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CancellationError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = pending_count - 1 \
             WHERE singleton = true AND pending_count > 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(CancellationError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, \
             payload_version, body) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(delivery_id.as_str())
        .bind(command.job_id.as_str())
        .bind(next_version)
        .bind(event.event_type.as_str())
        .bind(i32::from(event.payload_version.get()))
        .bind(&event.body)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        insert_audit(
            &mut tx,
            &namespace,
            &tenant,
            &provider,
            command,
            "job_cancelled",
        )
        .await?;
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(CancellationOutcome::Cancelled {
            delivery_id,
            transition_version: version,
        })
    }
}

impl CancellationRepository for PostgresCancellationRepository {
    fn cancel<'a>(
        &'a self,
        command: &'a CancellationCommand,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> CancellationFuture<'a> {
        Box::pin(self.cancel_with_retry(command, event, outbox_limits, None))
    }
}

async fn insert_audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    namespace: &str,
    tenant: &str,
    provider: &str,
    command: &CancellationCommand,
    action: &str,
) -> Result<(), TransactionFailure<CancellationError>> {
    sqlx::query(
        "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action, reason) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(namespace)
    .bind(tenant)
    .bind(provider)
    .bind(command.job_id.as_str())
    .bind(command.actor.as_str())
    .bind(action)
    .bind(command.reason.as_str())
    .execute(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(())
}

fn transition_version(value: i64) -> Result<TransitionVersion, CancellationError> {
    u64::try_from(value)
        .ok()
        .and_then(|value| TransitionVersion::new(value).ok())
        .ok_or(CancellationError::InconsistentState)
}
fn unavailable(_: sqlx::Error) -> CancellationError {
    CancellationError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> CancellationError {
    CancellationError::InconsistentState
}

impl ScopedCancellationRepository for PostgresCancellationRepository {
    fn cancel_scoped<'a>(
        &'a self,
        command: &'a ScopedCancellationCommand,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> CancellationFuture<'a> {
        Box::pin(async move {
            let cancel = CancellationCommand {
                job_id: command.scope.job_id.clone(),
                actor: command.actor.clone(),
                reason: command.reason.clone(),
            };
            self.cancel_with_retry(&cancel, event, outbox_limits, Some(&command.scope))
                .await
        })
    }
}
