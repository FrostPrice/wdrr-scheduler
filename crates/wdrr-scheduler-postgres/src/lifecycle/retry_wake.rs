//! Audited readiness adjustment for one existing retry cycle.
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction};
use wdrr_scheduler_core::{
    JobInspectionScope, RetryWakeCommand, RetryWakeError as Error, RetryWakeFuture,
    RetryWakeOutcome as Outcome, RetryWakeRepository, ScopedRetryWakeCommand,
    ScopedRetryWakeRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresRetryWakeRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresRetryWakeRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed aborts without changing the observed retry version or scope.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }
    async fn wake_with_retry(
        &self,
        command: &RetryWakeCommand,
        scope: Option<&JobInspectionScope>,
    ) -> Result<Outcome, Error> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.wake_inner(command, scope),
            unavailable,
        )
        .await
    }

    async fn wake_inner(
        &self,
        command: &RetryWakeCommand,
        scope: Option<&JobInspectionScope>,
    ) -> Result<Outcome, TransactionFailure<Error>> {
        // Discover routing without taking a job lock ahead of the partition.
        let identity = if let Some(scope) = scope {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5")
                .bind(command.job_id.as_str()).bind(scope.partition.namespace.as_str()).bind(scope.partition.tenant.as_str()).bind(scope.partition.provider.as_str()).bind(scope.effective_user.as_str())
                .fetch_optional(&self.pool).await.map_err(TransactionFailure::Storage)?
        } else {
            sqlx::query("SELECT namespace, tenant, provider, effective_user FROM scheduler_jobs WHERE job_id = $1")
                .bind(command.job_id.as_str()).fetch_optional(&self.pool).await.map_err(TransactionFailure::Storage)?
        };
        let Some(identity) = identity else {
            return Ok(Outcome::NotFound);
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::wake_locked(&mut tx, command, scope, &identity).await;
        if matches!(&result, Ok(Outcome::Woken { .. })) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn wake_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &RetryWakeCommand,
        scope: Option<&JobInspectionScope>,
        identity: &sqlx::postgres::PgRow,
    ) -> Result<Outcome, TransactionFailure<Error>> {
        let namespace: String = identity.try_get("namespace").map_err(inconsistent)?;
        let tenant: String = identity.try_get("tenant").map_err(inconsistent)?;
        let provider: String = identity.try_get("provider").map_err(inconsistent)?;
        let user: String = identity.try_get("effective_user").map_err(inconsistent)?;
        let partition = sqlx::query("SELECT 1 FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE")
            .bind(&namespace).bind(&tenant).bind(&provider).fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        if partition.is_none() {
            return if scope.is_some() {
                Ok(Outcome::NotFound)
            } else {
                Err(Error::InconsistentState.into())
            };
        }
        let queue = sqlx::query("SELECT head_sequence, next_sequence, pending_count FROM scheduler_user_queues WHERE namespace = $1 AND tenant = $2 AND provider = $3 AND effective_user = $4 FOR UPDATE")
            .bind(&namespace).bind(&tenant).bind(&provider).bind(&user).fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let Some(queue) = queue else {
            return if scope.is_some() {
                Ok(Outcome::NotFound)
            } else {
                Err(Error::InconsistentState.into())
            };
        };
        let scope_predicate = if scope.is_some() {
            " AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5"
        } else {
            ""
        };
        let sql = format!(
            "SELECT namespace, tenant, provider, effective_user, user_sequence, state, transition_version, cancellation_requested, ready_at, expires_at, (lease_token IS NULL AND lease_owner IS NULL AND lease_expires_at IS NULL AND handoff_expires_at IS NULL AND attempt_started_at IS NULL) AS unleased FROM scheduler_jobs WHERE job_id = $1{scope_predicate} FOR UPDATE"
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
            .fetch_optional(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let Some(job) = job else {
            return Ok(Outcome::NotFound);
        };
        if job.try_get::<&str, _>("namespace").map_err(inconsistent)? != namespace
            || job.try_get::<&str, _>("tenant").map_err(inconsistent)? != tenant
            || job.try_get::<&str, _>("provider").map_err(inconsistent)? != provider
            || job
                .try_get::<&str, _>("effective_user")
                .map_err(inconsistent)?
                != user
        {
            return Err(Error::InconsistentState.into());
        }
        let version: i64 = job.try_get("transition_version").map_err(inconsistent)?;
        let current = u64::try_from(version).map_err(inconsistent)?;
        if current != command.expected_transition_version.get() {
            return Ok(Outcome::StaleVersion { current });
        }
        match job.try_get::<&str, _>("state").map_err(inconsistent)? {
            "retry_wait" => (),
            "pending" | "leased" | "succeeded" | "failed" | "expired" | "cancelled"
            | "sidelined" => return Ok(Outcome::NotRetryWait),
            _ => return Err(Error::InconsistentState.into()),
        }
        if !job.try_get::<bool, _>("unleased").map_err(inconsistent)? {
            return Err(Error::InconsistentState.into());
        }
        if job
            .try_get::<bool, _>("cancellation_requested")
            .map_err(inconsistent)?
        {
            return Ok(Outcome::CancellationRequested);
        }
        if queue
            .try_get::<Option<i64>, _>("head_sequence")
            .map_err(inconsistent)?
            != Some(job.try_get("user_sequence").map_err(inconsistent)?)
        {
            return Ok(Outcome::NotQueueHead);
        }
        // A matching stored pointer can still skip an earlier active job.
        crate::queue::lease::position(tx, &queue, &job, Error::InconsistentState).await?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let deadline: DateTime<Utc> = job.try_get("expires_at").map_err(inconsistent)?;
        if deadline <= now {
            return Ok(Outcome::BusinessDeadlineElapsed);
        }
        let previous: DateTime<Utc> = job.try_get("ready_at").map_err(inconsistent)?;
        // The response and reporting audit both require a four-digit year.
        if !crate::timestamp::exportable(&previous) {
            return Err(Error::InconsistentState.into());
        }
        if previous <= now {
            return Ok(Outcome::AlreadyReady {
                ready_at: previous.into(),
            });
        }
        let changed = sqlx::query("UPDATE scheduler_jobs SET ready_at = $2 WHERE job_id = $1 AND state = 'retry_wait' AND transition_version = $3 AND NOT cancellation_requested AND ready_at > $2 AND expires_at > clock_timestamp()")
            .bind(command.job_id.as_str()).bind(now).bind(version).execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        if changed.rows_affected() != 1 {
            let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut **tx)
                .await
                .map_err(TransactionFailure::Storage)?;
            return if deadline <= after {
                Ok(Outcome::BusinessDeadlineElapsed)
            } else {
                Err(Error::InconsistentState.into())
            };
        }
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, effective_user, job_id, actor, action, reason, previous_retry_ready_at, corrected_retry_ready_at, retry_wake_transition_version) VALUES ($1, $2, $3, $4, $5, $6, 'retry-woken', $7, $8, $9, $10)")
            .bind(&namespace).bind(&tenant).bind(&provider).bind(&user).bind(command.job_id.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(previous).bind(now).bind(version)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let after: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        if deadline <= after {
            return Ok(Outcome::BusinessDeadlineElapsed);
        }
        Ok(Outcome::Woken {
            previous_ready_at: previous.into(),
            ready_at: now.into(),
        })
    }
}
impl RetryWakeRepository for PostgresRetryWakeRepository {
    fn wake_retry<'a>(&'a self, command: &'a RetryWakeCommand) -> RetryWakeFuture<'a> {
        Box::pin(self.wake_with_retry(command, None))
    }
}
impl ScopedRetryWakeRepository for PostgresRetryWakeRepository {
    fn wake_scoped_retry<'a>(&'a self, command: &'a ScopedRetryWakeCommand) -> RetryWakeFuture<'a> {
        Box::pin(async move {
            let wake = RetryWakeCommand {
                job_id: command.scope.job_id.clone(),
                expected_transition_version: command.expected_transition_version,
                actor: command.actor.clone(),
                reason: command.reason.clone(),
            };
            self.wake_with_retry(&wake, Some(&command.scope)).await
        })
    }
}
fn unavailable(_: sqlx::Error) -> Error {
    Error::Unavailable
}
fn inconsistent(_: impl std::fmt::Debug) -> Error {
    Error::InconsistentState
}
