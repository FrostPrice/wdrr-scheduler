//! PostgreSQL admission adapter. Policy rows must be provisioned explicitly.
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction, migrate::Migrate};

use wdrr_scheduler_core::{
    AdmissionError, AdmissionFuture, AdmissionOutcome, AdmissionRepository, DisplayAlias,
    ErrorCode, JobPayload, NewJob,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

/// Applies the versioned scheduler schema to a dedicated PostgreSQL database.
/// Quiesce claim writers during upgrades. If preflight refuses a leased
/// FIFO, follow docs/operations/recover-workers.md for bounded queue repair
/// and fenced recovery before retrying migration.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    let mut connection = pool.acquire().await?;
    // SQLx uses a session advisory lock. Never pool a session that could
    // still hold it if the caller cancels during acquisition or migration.
    connection.close_on_drop();
    connection.lock().await?;
    let result = async {
        sqlx::query(include_str!("fifo_lease_preflight.sql"))
            .execute(&mut *connection)
            .await?;
        // Hold the same lock through SQLx history validation and all DDL.
        sqlx::migrate!("./migrations")
            .set_locking(false)
            .run_direct(&mut *connection)
            .await
    }
    .await;
    connection.unlock().await?;
    result
}

/// Durable admission implementation. A missing capacity or partition policy
/// rejects new work; neither is silently created with deployment defaults.
#[derive(Clone)]
pub struct PostgresAdmissionRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresAdmissionRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retries only known PostgreSQL transaction aborts under explicit limits.
    /// Connection errors/unknown commits remain sanitized unavailable results.
    ///
    /// ```
    /// use std::{num::NonZeroU16, sync::Arc};
    /// use sqlx::PgPool;
    /// use wdrr_scheduler_core::RetryBackoff;
    /// use wdrr_scheduler_postgres::{
    ///     PostgresAdmissionRepository, TransactionRetryJitter, TransactionRetryPolicy,
    /// };
    /// fn configure(
    ///     pool: PgPool,
    ///     max_attempts: NonZeroU16,
    ///     backoff: RetryBackoff,
    ///     jitter: Arc<dyn TransactionRetryJitter>,
    /// ) -> PostgresAdmissionRepository {
    ///     PostgresAdmissionRepository::with_transaction_retry(pool,
    ///         TransactionRetryPolicy { max_attempts, backoff, jitter })
    /// }
    /// ```
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    /// Admit a job and set the display alias if this admission creates its user queue.
    /// The alias is queue metadata and is excluded from immutable job comparison.
    pub async fn admit_with_user_alias(
        &self,
        job: &NewJob,
        alias: &DisplayAlias,
    ) -> Result<AdmissionOutcome, AdmissionError> {
        self.admit_with_retry(job, Some(alias)).await
    }

    async fn admit_with_retry(
        &self,
        job: &NewJob,
        alias: Option<&DisplayAlias>,
    ) -> Result<AdmissionOutcome, AdmissionError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.admit_inner(job, alias),
            unavailable,
        )
        .await
    }
}

impl AdmissionRepository for PostgresAdmissionRepository {
    fn admit<'a>(&'a self, job: &'a NewJob) -> AdmissionFuture<'a> {
        Box::pin(async move { self.admit_with_retry(job, None).await })
    }
}

fn code(value: &'static str) -> ErrorCode {
    ErrorCode::new(value).expect("static error code is valid")
}

fn unavailable(_: sqlx::Error) -> AdmissionError {
    AdmissionError::Unavailable {
        code: code("postgres-unavailable"),
    }
}

fn rejected(value: &'static str) -> AdmissionError {
    AdmissionError::Rejected { code: code(value) }
}

fn database_timestamp(value: SystemTime) -> Option<DateTime<Utc>> {
    let micros = i64::try_from(value.duration_since(UNIX_EPOCH).ok()?.as_micros()).ok()?;
    DateTime::<Utc>::from_timestamp_micros(micros)
}

fn input_matches(row: &sqlx::postgres::PgRow, job: &NewJob) -> bool {
    let (kind, version, bytes, reference) = match &job.payload {
        JobPayload::Inline { version, bytes } => (
            "inline",
            i32::from(version.get()),
            Some(bytes.as_slice()),
            None,
        ),
        JobPayload::Reference { version, key } => (
            "reference",
            i32::from(version.get()),
            None,
            Some(key.as_str()),
        ),
    };
    let stored_bytes: Option<Vec<u8>> = row.get("payload_bytes");
    let stored_reference: Option<String> = row.get("payload_reference");
    let digest: Option<Vec<u8>> = row.get("payload_digest");
    let content_matches = if let Some(digest) = digest {
        let content = bytes.unwrap_or_else(|| reference.expect("payload content").as_bytes());
        Sha256::digest(content).as_slice() == digest.as_slice()
    } else {
        stored_bytes.as_deref() == bytes && stored_reference.as_deref() == reference
    };
    let stored_expiry: DateTime<Utc> = row.get("expires_at");
    let requested_expiry = database_timestamp(job.expires_at);
    row.get::<String, _>("namespace") == job.partition.namespace.as_str()
        && row.get::<String, _>("tenant") == job.partition.tenant.as_str()
        && row.get::<String, _>("provider") == job.partition.provider.as_str()
        && row.get::<String, _>("effective_user") == job.effective_user.as_str()
        && row.get::<Option<String>, _>("original_user").as_deref()
            == job.original_user.as_ref().map(|id| id.as_str())
        && row.get::<String, _>("application_reference") == job.application_reference.as_str()
        && row.get::<i32, _>("cost") == job.cost.get() as i32
        && row.get::<String, _>("payload_kind") == kind
        && row.get::<i32, _>("payload_version") == version
        && content_matches
        && requested_expiry.is_some_and(|expiry| stored_expiry == expiry)
}

async fn existing(
    tx: &mut Transaction<'_, Postgres>,
    job: &NewJob,
) -> Result<Option<bool>, TransactionFailure<AdmissionError>> {
    let row = sqlx::query(
        "SELECT namespace, tenant, provider, effective_user, original_user, \
         application_reference, cost, payload_kind, payload_version, payload_bytes, \
         payload_reference, payload_digest, expires_at FROM scheduler_jobs WHERE job_id = $1",
    )
    .bind(job.id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    Ok(row.map(|row| input_matches(&row, job)))
}

impl PostgresAdmissionRepository {
    async fn admit_inner(
        &self,
        job: &NewJob,
        alias: Option<&DisplayAlias>,
    ) -> Result<AdmissionOutcome, TransactionFailure<AdmissionError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::admit_locked(&mut tx, job, alias).await;
        match &result {
            Ok(AdmissionOutcome::Accepted) => {
                tx.commit().await.map_err(TransactionFailure::Storage)?;
            }
            _ => {
                // The capacity lock is shared across all partitions. Finish
                // rollback before reporting a refusal, duplicate or retry.
                tx.rollback().await.map_err(unavailable)?;
            }
        }
        result
    }

    async fn admit_locked(
        tx: &mut Transaction<'_, Postgres>,
        job: &NewJob,
        alias: Option<&DisplayAlias>,
    ) -> Result<AdmissionOutcome, TransactionFailure<AdmissionError>> {
        if let Some(matches) = existing(tx, job).await? {
            return if matches {
                Ok(AdmissionOutcome::AlreadyPresent)
            } else {
                Err(AdmissionError::ConflictingJobId.into())
            };
        }

        // This singleton is the admission lock for globally unique job IDs and
        // exact global pending capacity, including across different partitions.
        let capacity = sqlx::query(
            "SELECT pending_count, max_pending FROM scheduler_capacity \
             WHERE singleton = true FOR UPDATE",
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or_else(|| rejected("capacity-not-configured"))?;
        if let Some(matches) = existing(tx, job).await? {
            return if matches {
                Ok(AdmissionOutcome::AlreadyPresent)
            } else {
                Err(AdmissionError::ConflictingJobId.into())
            };
        }

        let partition = sqlx::query(
            "SELECT mode, max_job_cost, max_inline_payload_bytes, max_pending, \
             max_user_pending, pending_count, default_weight FROM scheduler_partitions \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE",
        )
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or_else(|| rejected("partition-not-configured"))?;
        if partition.get::<String, _>("mode") != "active" {
            return Err(rejected("partition-not-active").into());
        }
        if i64::from(job.cost.get()) > i64::from(partition.get::<i32, _>("max_job_cost")) {
            return Err(rejected("cost-above-maximum").into());
        }
        if let JobPayload::Inline { bytes, .. } = &job.payload
            && bytes.len() as u64 > partition.get::<i64, _>("max_inline_payload_bytes") as u64
        {
            return Err(rejected("payload-too-large").into());
        }
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let expiry = database_timestamp(job.expires_at)
            .filter(crate::timestamp::exportable)
            .ok_or_else(|| {
                if job.expires_at < UNIX_EPOCH {
                    AdmissionError::Expired
                } else {
                    rejected("deadline-out-of-range")
                }
            })?;
        if expiry <= now {
            return Err(AdmissionError::Expired.into());
        }
        if capacity.get::<i64, _>("pending_count") >= capacity.get::<i64, _>("max_pending")
            || partition.get::<i64, _>("pending_count") >= partition.get::<i64, _>("max_pending")
        {
            return Err(AdmissionError::CapacityExceeded.into());
        }

        sqlx::query(
            "INSERT INTO scheduler_user_queues \
             (namespace, tenant, provider, effective_user, weight, display_alias) VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (namespace, tenant, provider, effective_user) DO UPDATE \
             SET ring_position = DEFAULT, deficit = 0, visit_funded = false \
             WHERE scheduler_user_queues.pending_count = 0",
        )
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .bind(job.effective_user.as_str())
        .bind(partition.get::<i32, _>("default_weight"))
        .bind(alias.map(DisplayAlias::as_str))
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let queue = sqlx::query(
            "SELECT next_sequence, pending_count, head_sequence FROM scheduler_user_queues \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 \
             FOR UPDATE",
        )
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .bind(job.effective_user.as_str())
        .fetch_one(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        // Metadata writers can hold the queue independently of the partition.
        // Anchor readiness and the deadline check after that wait.
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if expiry <= now {
            return Err(AdmissionError::Expired.into());
        }
        let queue_count: i64 = queue.get("pending_count");
        if queue_count >= partition.get::<i64, _>("max_user_pending") {
            return Err(AdmissionError::CapacityExceeded.into());
        }
        let sequence: i64 = queue.get("next_sequence");
        let next_sequence = sequence
            .checked_add(1)
            .ok_or_else(|| rejected("sequence-exhausted"))?;
        let (kind, version, bytes, reference) = match &job.payload {
            JobPayload::Inline { version, bytes } => (
                "inline",
                i32::from(version.get()),
                Some(bytes.as_slice()),
                None,
            ),
            JobPayload::Reference { version, key } => (
                "reference",
                i32::from(version.get()),
                None,
                Some(key.as_str()),
            ),
        };
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, original_user, application_reference, cost, payload_kind, \
             payload_version, payload_bytes, payload_reference, ready_at, expires_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
        )
        .bind(job.id.as_str())
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .bind(job.effective_user.as_str())
        .bind(sequence)
        .bind(job.original_user.as_ref().map(|id| id.as_str()))
        .bind(job.application_reference.as_str())
        .bind(job.cost.get() as i32)
        .bind(kind)
        .bind(version)
        .bind(bytes)
        .bind(reference)
        .bind(now)
        .bind(expiry)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "UPDATE scheduler_user_queues SET next_sequence = $5, pending_count = pending_count + 1, \
             head_sequence = COALESCE(head_sequence, $6) \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4",
        )
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .bind(job.effective_user.as_str())
        .bind(next_sequence)
        .bind(sequence)
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query(
            "UPDATE scheduler_partitions SET pending_count = pending_count + 1 \
             WHERE namespace = $1 AND tenant = $2 AND provider = $3",
        )
        .bind(job.partition.namespace.as_str())
        .bind(job.partition.tenant.as_str())
        .bind(job.partition.provider.as_str())
        .execute(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count + 1 WHERE singleton = true")
            .execute(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        // The job insert and counter writes can outlast the check made
        // under the queue lock. Roll back all admission writes together.
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if expiry <= after {
            return Err(AdmissionError::Expired.into());
        }
        Ok(AdmissionOutcome::Accepted)
    }
}
