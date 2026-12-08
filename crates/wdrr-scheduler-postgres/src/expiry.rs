//! Bounded, transactional expiry of due jobs with no active worker lease.

use std::num::NonZeroU16;

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    DeliveryId, ExpiredJob, ExpiryBatch, ExpiryError, ExpiryEvent, ExpiryFuture, ExpiryRepository,
    JobExpiryCommand, JobExpiryFuture, JobExpiryOutcome, JobExpiryRepository, JobId,
    JobInspectionScope, OutboxEnvelope, OutboxLimits, PartitionExpiryCommand,
    PartitionExpiryRepository, ScopedJobExpiryCommand, ScopedJobExpiryRepository,
    TransitionVersion,
};

use crate::{
    outbox_delivery::delivery_id,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};

#[derive(Clone)]
pub struct PostgresExpiryRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

struct Candidate {
    namespace: String,
    tenant: String,
    provider: String,
    user: String,
    job_id: String,
}

impl PostgresExpiryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed aborts per candidate; never replay an expiry batch.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn expire_inner(
        &self,
        limit: NonZeroU16,
        event: &ExpiryEvent,
        limits: OutboxLimits,
    ) -> Result<ExpiryBatch, ExpiryError> {
        // Discovery holds no locks. Every candidate is rechecked after taking
        // the shared state locks in the documented global/partition/queue/job order.
        let rows = sqlx::query(
            "SELECT namespace, tenant, provider, effective_user, job_id \
             FROM scheduler_jobs WHERE state IN ('pending', 'retry_wait') \
             AND expires_at <= clock_timestamp() ORDER BY expires_at, job_id LIMIT $1",
        )
        .bind(i64::from(limit.get()))
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let mut expired = Vec::with_capacity(rows.len());
        for row in rows {
            let candidate = Candidate {
                namespace: row.try_get("namespace").map_err(inconsistent)?,
                tenant: row.try_get("tenant").map_err(inconsistent)?,
                provider: row.try_get("provider").map_err(inconsistent)?,
                user: row.try_get("effective_user").map_err(inconsistent)?,
                job_id: row.try_get("job_id").map_err(inconsistent)?,
            };
            if let JobExpiryOutcome::Expired(job) = self
                .expire_one(&candidate, event, limits, "expiry_reaper", None)
                .await?
            {
                expired.push(job);
            }
        }
        Ok(ExpiryBatch { expired })
    }

    async fn expire_partition_inner(
        &self,
        command: &PartitionExpiryCommand,
        event: &ExpiryEvent,
        limits: OutboxLimits,
    ) -> Result<ExpiryBatch, ExpiryError> {
        let key = &command.partition;
        let rows = sqlx::query(
            "SELECT effective_user, job_id FROM scheduler_jobs WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 AND state IN ('pending', 'retry_wait') \
             AND expires_at <= statement_timestamp() ORDER BY expires_at, job_id LIMIT $4",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(i64::from(command.limit.get()))
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let mut expired = Vec::with_capacity(rows.len());
        for row in rows {
            let candidate = Candidate {
                namespace: key.namespace.as_str().to_owned(),
                tenant: key.tenant.as_str().to_owned(),
                provider: key.provider.as_str().to_owned(),
                user: row.try_get("effective_user").map_err(inconsistent)?,
                job_id: row.try_get("job_id").map_err(inconsistent)?,
            };
            if let JobExpiryOutcome::Expired(job) = self
                .expire_one(
                    &candidate,
                    event,
                    limits,
                    command.actor.as_str(),
                    Some(command.reason.as_str()),
                )
                .await?
            {
                expired.push(job);
            }
        }
        Ok(ExpiryBatch { expired })
    }

    async fn expire_job_inner(
        &self,
        command: &JobExpiryCommand,
        event: &ExpiryEvent,
        limits: OutboxLimits,
        scope: Option<&JobInspectionScope>,
    ) -> Result<JobExpiryOutcome, ExpiryError> {
        let row = if let Some(scope) = scope {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5")
                .bind(command.job_id.as_str()).bind(scope.partition.namespace.as_str()).bind(scope.partition.tenant.as_str()).bind(scope.partition.provider.as_str()).bind(scope.effective_user.as_str())
                .fetch_optional(&self.pool).await.map_err(unavailable)?
        } else {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1")
                .bind(command.job_id.as_str()).fetch_optional(&self.pool).await.map_err(unavailable)?
        };
        let Some(row) = row else {
            return Ok(JobExpiryOutcome::NotFound);
        };
        let candidate = Candidate {
            namespace: row.try_get("namespace").map_err(inconsistent)?,
            tenant: row.try_get("tenant").map_err(inconsistent)?,
            provider: row.try_get("provider").map_err(inconsistent)?,
            user: row.try_get("effective_user").map_err(inconsistent)?,
            job_id: command.job_id.as_str().to_owned(),
        };
        self.expire_one(
            &candidate,
            event,
            limits,
            command.actor.as_str(),
            Some(command.reason.as_str()),
        )
        .await
    }

    async fn expire_one(
        &self,
        candidate: &Candidate,
        event: &ExpiryEvent,
        limits: OutboxLimits,
        actor: &str,
        reason: Option<&str>,
    ) -> Result<JobExpiryOutcome, ExpiryError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.expire_one_inner(candidate, event, limits, actor, reason),
            unavailable,
        )
        .await
    }

    async fn expire_one_inner(
        &self,
        candidate: &Candidate,
        event: &ExpiryEvent,
        limits: OutboxLimits,
        actor: &str,
        reason: Option<&str>,
    ) -> Result<JobExpiryOutcome, TransactionFailure<ExpiryError>> {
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
        .ok_or(ExpiryError::InconsistentState)?;
        let partition = sqlx::query(
            "SELECT pending_count FROM scheduler_partitions WHERE namespace = $1 \
             AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(&candidate.namespace)
        .bind(&candidate.tenant)
        .bind(&candidate.provider)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(partition) = partition else {
            return Ok(JobExpiryOutcome::NotFound);
        };
        let queue = sqlx::query(
            "SELECT head_sequence, pending_count FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
             AND effective_user = $4 FOR UPDATE",
        )
        .bind(&candidate.namespace)
        .bind(&candidate.tenant)
        .bind(&candidate.provider)
        .bind(&candidate.user)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return Ok(JobExpiryOutcome::NotFound);
        };
        let job = sqlx::query(
            "SELECT state, namespace, tenant, provider, effective_user, user_sequence, \
             expires_at, transition_version FROM scheduler_jobs WHERE job_id = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5 FOR UPDATE",
        )
        .bind(&candidate.job_id)
        .bind(&candidate.namespace).bind(&candidate.tenant).bind(&candidate.provider).bind(&candidate.user)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(JobExpiryOutcome::NotFound);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != candidate.namespace
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != candidate.tenant
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != candidate.provider
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != candidate.user
        {
            return Ok(JobExpiryOutcome::NotFound);
        }
        let state: &str = job.try_get("state").map_err(inconsistent)?;
        if state == "expired" {
            let stored_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
            let version = TransitionVersion::new(
                u64::try_from(stored_version).map_err(|_| ExpiryError::InconsistentState)?,
            )
            .map_err(|_| ExpiryError::InconsistentState)?;
            let stored: Option<String> = sqlx::query_scalar(
                "SELECT delivery_id FROM scheduler_outbox WHERE job_id = $1 AND transition_version = $2"
            ).bind(&candidate.job_id).bind(stored_version).fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?;
            return Ok(JobExpiryOutcome::AlreadyExpired(ExpiredJob {
                job_id: JobId::new(candidate.job_id.clone())
                    .map_err(|_| ExpiryError::InconsistentState)?,
                delivery_id: DeliveryId::new(stored.ok_or(ExpiryError::InconsistentState)?)
                    .map_err(|_| ExpiryError::InconsistentState)?,
                transition_version: version,
            }));
        }
        if state == "leased" {
            return Ok(JobExpiryOutcome::Leased);
        }
        if !matches!(state, "pending" | "retry_wait") {
            return Ok(JobExpiryOutcome::AlreadyTerminal);
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if job
            .try_get::<DateTime<Utc>, _>("expires_at")
            .map_err(inconsistent)?
            > now
        {
            return Ok(JobExpiryOutcome::NotDue);
        }
        let count: i64 = queue.try_get("pending_count").map_err(inconsistent)?;
        if count <= 0
            || partition
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
            || capacity
                .try_get::<i64, _>("pending_count")
                .map_err(inconsistent)?
                <= 0
        {
            return Err(ExpiryError::InconsistentState.into());
        }
        let sequence: i64 = job.try_get("user_sequence").map_err(inconsistent)?;
        let head: Option<i64> = queue.try_get("head_sequence").map_err(inconsistent)?;
        let next_head = if head == Some(sequence) {
            let next: Option<i64> = sqlx::query_scalar(
                "SELECT MIN(user_sequence) FROM scheduler_jobs WHERE namespace = $1 \
                 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
                 AND user_sequence > $5 AND state IN ('pending', 'leased', 'retry_wait')",
            )
            .bind(&candidate.namespace)
            .bind(&candidate.tenant)
            .bind(&candidate.provider)
            .bind(&candidate.user)
            .bind(sequence)
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            if (count == 1) != next.is_none() {
                return Err(ExpiryError::InconsistentState.into());
            }
            next
        } else if head.is_some_and(|value| value < sequence) && count > 1 {
            head
        } else {
            return Err(ExpiryError::InconsistentState.into());
        };
        let old_version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let next_version = old_version
            .checked_add(1)
            .ok_or(ExpiryError::VersionExhausted)?;
        let version = TransitionVersion::new(
            u64::try_from(next_version).map_err(|_| ExpiryError::InconsistentState)?,
        )
        .map_err(|_| ExpiryError::InconsistentState)?;
        let job_id =
            JobId::new(candidate.job_id.clone()).map_err(|_| ExpiryError::InconsistentState)?;
        let delivery_id =
            delivery_id(&candidate.job_id, next_version).ok_or(ExpiryError::InconsistentState)?;
        limits
            .validate_new_event(&OutboxEnvelope {
                delivery_id: delivery_id.clone(),
                job_id: job_id.clone(),
                transition_version: version,
                event_type: event.event_type.clone(),
                payload_version: event.payload_version,
                body: event.body.clone(),
            })
            .map_err(|_| ExpiryError::BodyTooLarge)?;
        let changed = sqlx::query(
            "UPDATE scheduler_jobs SET state = 'expired', transition_version = $2 \
             WHERE job_id = $1 AND state IN ('pending', 'retry_wait') \
             AND expires_at <= clock_timestamp()",
        )
        .bind(&candidate.job_id)
        .bind(next_version)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Ok(JobExpiryOutcome::NotFound);
        }
        let changed = sqlx::query(
            "UPDATE scheduler_user_queues SET pending_count = pending_count - 1, \
             head_sequence = $5, deficit = CASE WHEN $5::bigint IS NULL THEN 0 ELSE deficit END, \
             visit_funded = CASE WHEN $5::bigint IS NULL THEN false ELSE visit_funded END \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             AND pending_count > 0",
        )
        .bind(&candidate.namespace)
        .bind(&candidate.tenant)
        .bind(&candidate.provider)
        .bind(&candidate.user)
        .bind(next_head)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExpiryError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count - 1 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND pending_count > 0",
        )
        .bind(&candidate.namespace)
        .bind(&candidate.tenant)
        .bind(&candidate.provider)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExpiryError::InconsistentState.into());
        }
        let changed = sqlx::query(
            "UPDATE scheduler_capacity SET pending_count = pending_count - 1 \
             WHERE singleton = true AND pending_count > 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(ExpiryError::InconsistentState.into());
        }
        sqlx::query(
            "INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, \
             event_type, payload_version, body) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(delivery_id.as_str())
        .bind(&candidate.job_id)
        .bind(next_version)
        .bind(event.event_type.as_str())
        .bind(i32::from(event.payload_version.get()))
        .bind(&event.body)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "INSERT INTO scheduler_audit (namespace, tenant, provider, job_id, actor, action, reason) \
             VALUES ($1, $2, $3, $4, $5, 'job_expired', $6)",
        )
        .bind(&candidate.namespace)
        .bind(&candidate.tenant)
        .bind(&candidate.provider)
        .bind(&candidate.job_id)
        .bind(actor)
        .bind(reason)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(JobExpiryOutcome::Expired(ExpiredJob {
            job_id,
            delivery_id,
            transition_version: version,
        }))
    }
}

impl ExpiryRepository for PostgresExpiryRepository {
    fn expire_due<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> ExpiryFuture<'a> {
        Box::pin(self.expire_inner(limit, event, outbox_limits))
    }
}

fn unavailable(_: sqlx::Error) -> ExpiryError {
    ExpiryError::Unavailable
}
fn inconsistent(_: sqlx::Error) -> ExpiryError {
    ExpiryError::InconsistentState
}

impl JobExpiryRepository for PostgresExpiryRepository {
    fn expire_job<'a>(
        &'a self,
        command: &'a JobExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> JobExpiryFuture<'a> {
        Box::pin(self.expire_job_inner(command, event, outbox_limits, None))
    }
}

impl PartitionExpiryRepository for PostgresExpiryRepository {
    fn expire_partition<'a>(
        &'a self,
        command: &'a PartitionExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> ExpiryFuture<'a> {
        Box::pin(self.expire_partition_inner(command, event, outbox_limits))
    }
}

impl ScopedJobExpiryRepository for PostgresExpiryRepository {
    fn expire_job_scoped<'a>(
        &'a self,
        command: &'a ScopedJobExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> JobExpiryFuture<'a> {
        Box::pin(async move {
            let expiry = JobExpiryCommand {
                job_id: command.scope.job_id.clone(),
                actor: command.actor.clone(),
                reason: command.reason.clone(),
            };
            self.expire_job_inner(&expiry, event, outbox_limits, Some(&command.scope))
                .await
        })
    }
}
