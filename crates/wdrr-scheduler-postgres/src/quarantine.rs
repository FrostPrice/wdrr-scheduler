//! Idempotent quarantine and tail release of unleased jobs.

use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    ApplicationReferenceId, DeliveryId, JobId, OutboxEnvelope, OutboxLimits, QuarantineCommand,
    QuarantineError, QuarantineEvent, QuarantineFuture, QuarantineOutcome, QuarantineRepository,
    ReleaseFuture, ReleaseOutcome, TransitionVersion,
};

use crate::outbox_delivery::delivery_id;

#[derive(Clone)]
pub struct PostgresQuarantineRepository {
    pool: PgPool,
}

impl PostgresQuarantineRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    async fn quarantine_inner(
        &self,
        command: &QuarantineCommand,
        event: &QuarantineEvent,
        limits: OutboxLimits,
    ) -> Result<QuarantineOutcome, QuarantineError> {
        // Identity discovery takes no job lock; the locked row is revalidated.
        let identity = sqlx::query(
            "SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1",
        ).bind(command.job_id.as_str()).fetch_optional(&self.pool).await.map_err(unavailable)?;
        let Some(identity) = identity else {
            return Ok(QuarantineOutcome::NotFound);
        };
        let namespace: String = identity.try_get("namespace").map_err(inconsistent)?;
        let tenant: String = identity.try_get("tenant").map_err(inconsistent)?;
        let provider: String = identity.try_get("provider").map_err(inconsistent)?;
        let user: String = identity.try_get("effective_user").map_err(inconsistent)?;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let capacity = sqlx::query(
            "SELECT pending_count FROM scheduler_capacity WHERE singleton = true FOR UPDATE",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?
        .ok_or(QuarantineError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(&namespace)
        .bind(&tenant)
        .bind(&provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(partition) = partition else {
            return Err(QuarantineError::InconsistentState);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user)
            .fetch_optional(&mut *tx).await.map_err(unavailable)?;
        let Some(queue) = queue else {
            return Err(QuarantineError::InconsistentState);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, \
             transition_version \
             FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(command.job_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(job) = job else {
            return Ok(QuarantineOutcome::NotFound);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != namespace
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != tenant
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != provider
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != user
        {
            return Err(QuarantineError::InconsistentState);
        }
        let state: &str = job.try_get("state").map_err(inconsistent)?;
        if state == "sidelined" {
            let stored_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
            let version = transition_version(stored_version)?;
            let stored: Option<String> = sqlx::query_scalar(
                "SELECT delivery_id FROM scheduler_outbox WHERE job_id = $1 AND transition_version = $2",
            ).bind(command.job_id.as_str()).bind(stored_version)
                .fetch_optional(&mut *tx).await.map_err(unavailable)?;
            let delivery_id = DeliveryId::new(stored.ok_or(QuarantineError::InconsistentState)?)
                .map_err(|_| QuarantineError::InconsistentState)?;
            return Ok(QuarantineOutcome::AlreadySidelined {
                delivery_id,
                transition_version: version,
            });
        }
        if state == "leased" {
            return Ok(QuarantineOutcome::Leased);
        }
        if !matches!(state, "pending" | "retry_wait") {
            return Ok(QuarantineOutcome::AlreadyTerminal);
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
            return Err(QuarantineError::InconsistentState);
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
            .map_err(unavailable)?;
            if (queue_count == 1) != next.is_none() {
                return Err(QuarantineError::InconsistentState);
            }
            next
        } else if head.is_some_and(|value| value < sequence) && queue_count > 1 {
            head
        } else {
            return Err(QuarantineError::InconsistentState);
        };
        let old_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let next_version = old_version
            .checked_add(1)
            .ok_or(QuarantineError::VersionExhausted)?;
        let version = transition_version(next_version)?;
        let delivery_id = delivery_id(command.job_id.as_str(), next_version)
            .ok_or(QuarantineError::InconsistentState)?;
        limits
            .validate_new_event(&OutboxEnvelope {
                delivery_id: delivery_id.clone(),
                job_id: command.job_id.clone(),
                transition_version: version,
                event_type: event.event_type.clone(),
                payload_version: event.payload_version,
                body: event.body.clone(),
            })
            .map_err(|_| QuarantineError::BodyTooLarge)?;
        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'sidelined', transition_version = $2 \
             WHERE job_id = $1 AND state IN ('pending', 'retry_wait')",
        )
        .bind(command.job_id.as_str())
        .bind(next_version)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET pending_count = pending_count - 1, head_sequence = $5, \
             deficit = CASE WHEN $5::bigint IS NULL THEN 0 ELSE deficit END, \
             visit_funded = CASE WHEN $5::bigint IS NULL THEN false ELSE visit_funded END \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND pending_count > 0",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user).bind(next_head)
            .execute(&mut *tx).await.map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count - 1 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND pending_count > 0",
        )
        .bind(&namespace)
        .bind(&tenant)
        .bind(&provider)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = pending_count - 1 \
             WHERE singleton = true AND pending_count > 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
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
        .map_err(unavailable)?;
        insert_audit(
            &mut tx,
            &namespace,
            &tenant,
            &provider,
            command,
            "job_sidelined",
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(QuarantineOutcome::Sidelined {
            delivery_id,
            transition_version: version,
        })
    }

    async fn release_inner(
        &self,
        command: &QuarantineCommand,
        successor_id: &JobId,
        application_reference: &ApplicationReferenceId,
        expires_at: SystemTime,
    ) -> Result<ReleaseOutcome, QuarantineError> {
        let identity = sqlx::query(
            "SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1",
        )
        .bind(command.job_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(unavailable)?;
        let Some(identity) = identity else {
            return Ok(ReleaseOutcome::NotFound);
        };
        let namespace: String = identity.try_get("namespace").map_err(inconsistent)?;
        let tenant: String = identity.try_get("tenant").map_err(inconsistent)?;
        let provider: String = identity.try_get("provider").map_err(inconsistent)?;
        let user: String = identity.try_get("effective_user").map_err(inconsistent)?;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let capacity = sqlx::query("SELECT pending_count, max_pending FROM scheduler_capacity WHERE singleton = true FOR UPDATE")
            .fetch_optional(&mut *tx).await.map_err(unavailable)?
            .ok_or(QuarantineError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT mode, pending_count, max_pending, max_user_pending, max_job_cost, \
             max_inline_payload_bytes FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(&namespace)
        .bind(&tenant)
        .bind(&provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?
        .ok_or(QuarantineError::InconsistentState)?;
        let queue = sqlx::query(
            "SELECT next_sequence, head_sequence, pending_count FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user)
            .fetch_optional(&mut *tx).await.map_err(unavailable)?
            .ok_or(QuarantineError::InconsistentState)?;
        let source = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, cost, payload_kind, \
             payload_bytes FROM scheduler_jobs WHERE job_id = $1 FOR UPDATE",
        )
        .bind(command.job_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(source) = source else {
            return Ok(ReleaseOutcome::NotFound);
        };
        if source
            .try_get::<&str, _>("namespace")
            .map_err(inconsistent)?
            != namespace
            || source.try_get::<&str, _>("tenant").map_err(inconsistent)? != tenant
            || source
                .try_get::<&str, _>("provider")
                .map_err(inconsistent)?
                != provider
            || source
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != user
        {
            return Err(QuarantineError::InconsistentState);
        }
        let linked = sqlx::query(
            "SELECT job_id, application_reference, expires_at FROM scheduler_jobs WHERE quarantine_source_job_id = $1",
        )
        .bind(command.job_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        if let Some(linked) = linked {
            return if linked.try_get::<&str, _>("job_id").map_err(inconsistent)?
                == successor_id.as_str()
                && linked
                    .try_get::<&str, _>("application_reference")
                    .map_err(inconsistent)?
                    == application_reference.as_str()
                && Some(
                    linked
                        .try_get::<DateTime<Utc>, _>("expires_at")
                        .map_err(inconsistent)?,
                ) == database_timestamp(expires_at)
            {
                Ok(ReleaseOutcome::AlreadyReleased)
            } else {
                Ok(ReleaseOutcome::ConflictingJobId)
            };
        }
        if source.try_get::<&str, _>("state").map_err(inconsistent)? != "sidelined" {
            return Ok(ReleaseOutcome::NotSidelined);
        }
        if command.job_id == *successor_id {
            return Ok(ReleaseOutcome::ConflictingJobId);
        }
        let existing: Option<String> =
            sqlx::query_scalar("SELECT job_id FROM scheduler_jobs WHERE job_id = $1")
                .bind(successor_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(unavailable)?;
        if existing.is_some() {
            return Ok(ReleaseOutcome::ConflictingJobId);
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(unavailable)?;
        let expiry = database_timestamp(expires_at);
        let Some(expiry) = expiry else {
            return Ok(ReleaseOutcome::Expired);
        };
        if expiry <= now {
            return Ok(ReleaseOutcome::Expired);
        }
        let full = capacity
            .try_get::<i64, _>("pending_count")
            .map_err(inconsistent)?
            >= capacity
                .try_get::<i64, _>("max_pending")
                .map_err(inconsistent)?
            || partition
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                >= partition
                    .try_get::<i64, _>("max_pending")
                    .map_err(inconsistent)?
            || queue
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                >= partition
                    .try_get::<i64, _>("max_user_pending")
                    .map_err(inconsistent)?;
        if full {
            return Ok(ReleaseOutcome::CapacityExceeded);
        }
        if partition.try_get::<&str, _>("mode").map_err(inconsistent)? != "active" {
            return Ok(ReleaseOutcome::PolicyRejected);
        }
        let cost: i32 = source.try_get("cost").map_err(inconsistent)?;
        let payload_kind: &str = source.try_get("payload_kind").map_err(inconsistent)?;
        let payload_bytes: Option<Vec<u8>> =
            source.try_get("payload_bytes").map_err(inconsistent)?;
        if cost
            > partition
                .try_get::<i32, _>("max_job_cost")
                .map_err(inconsistent)?
            || (payload_kind == "inline"
                && payload_bytes.as_ref().is_some_and(|bytes| {
                    i64::try_from(bytes.len()).unwrap_or(i64::MAX)
                        > partition.get::<i64, _>("max_inline_payload_bytes")
                }))
        {
            return Ok(ReleaseOutcome::PolicyRejected);
        }
        let sequence: i64 = queue.try_get("next_sequence").map_err(inconsistent)?;
        let next_sequence = sequence
            .checked_add(1)
            .ok_or(QuarantineError::SequenceExhausted)?;
        let inserted = sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, original_user, application_reference, cost, payload_kind, payload_version, \
             payload_bytes, payload_reference, ready_at, expires_at, quarantine_source_job_id) \
             SELECT $2, namespace, tenant, provider, effective_user, $3, original_user, \
             $6, cost, payload_kind, payload_version, payload_bytes, \
             payload_reference, $4, $5, job_id FROM scheduler_jobs WHERE job_id = $1 AND state = 'sidelined'",
        ).bind(command.job_id.as_str()).bind(successor_id.as_str()).bind(sequence).bind(now).bind(expiry).bind(application_reference.as_str())
            .execute(&mut *tx).await.map_err(unavailable)?;
        if inserted.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET next_sequence = $5, pending_count = pending_count + 1, \
             head_sequence = COALESCE(head_sequence, $6) WHERE namespace = $1 AND tenant = $2 \
             AND provider = $3 AND effective_user = $4",
        ).bind(&namespace).bind(&tenant).bind(&provider).bind(&user)
            .bind(next_sequence).bind(sequence).execute(&mut *tx).await.map_err(unavailable)?;
        if changed.rows_affected() != 1 {
            return Err(QuarantineError::InconsistentState);
        }
        sqlx::query("UPDATE scheduler_partitions SET pending_count = pending_count + 1 WHERE namespace = $1 AND tenant = $2 AND provider = $3")
            .bind(&namespace).bind(&tenant).bind(&provider).execute(&mut *tx).await.map_err(unavailable)?;
        sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count + 1 WHERE singleton = true")
            .execute(&mut *tx).await.map_err(unavailable)?;
        insert_audit(
            &mut tx,
            &namespace,
            &tenant,
            &provider,
            command,
            "job_released",
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(ReleaseOutcome::Released)
    }
}

impl QuarantineRepository for PostgresQuarantineRepository {
    fn quarantine<'a>(
        &'a self,
        command: &'a QuarantineCommand,
        event: &'a QuarantineEvent,
        outbox_limits: OutboxLimits,
    ) -> QuarantineFuture<'a> {
        Box::pin(self.quarantine_inner(command, event, outbox_limits))
    }

    fn release<'a>(
        &'a self,
        command: &'a QuarantineCommand,
        successor_id: &'a JobId,
        application_reference: &'a ApplicationReferenceId,
        expires_at: SystemTime,
    ) -> ReleaseFuture<'a> {
        Box::pin(self.release_inner(command, successor_id, application_reference, expires_at))
    }
}

fn database_timestamp(value: SystemTime) -> Option<DateTime<Utc>> {
    let micros = i64::try_from(value.duration_since(UNIX_EPOCH).ok()?.as_micros()).ok()?;
    DateTime::<Utc>::from_timestamp_micros(micros)
}

async fn insert_audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    namespace: &str,
    tenant: &str,
    provider: &str,
    command: &QuarantineCommand,
    action: &str,
) -> Result<(), QuarantineError> {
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
    .map_err(unavailable)?;
    Ok(())
}

fn transition_version(value: i64) -> Result<TransitionVersion, QuarantineError> {
    u64::try_from(value)
        .ok()
        .and_then(|value| TransitionVersion::new(value).ok())
        .ok_or(QuarantineError::InconsistentState)
}
fn unavailable(_: sqlx::Error) -> QuarantineError {
    QuarantineError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> QuarantineError {
    QuarantineError::InconsistentState
}
