use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::time::Duration;
use wdrr_scheduler_core::{
    InspectionError, InspectionFuture, UserRateCommand, UserRateError, UserRateFuture,
    UserRateInspectionRepository, UserRateKey, UserRateLimit, UserRateOutcome, UserRateRepository,
    UserRateSnapshot,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

const COLUMNS: &str = "start_interval_us, policy_version, last_start_at, next_allowed_at";
#[derive(Clone)]
pub struct PostgresUserRateRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresUserRateRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed aborts with the original desired policy and audit identity.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }
    async fn set_inner(
        &self,
        command: &UserRateCommand,
    ) -> Result<UserRateOutcome, TransactionFailure<UserRateError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_locked(&mut tx, command).await;
        if matches!(&result, Ok(UserRateOutcome::Changed(_))) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn set_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &UserRateCommand,
    ) -> Result<UserRateOutcome, TransactionFailure<UserRateError>> {
        let (scope, namespace, tenant, provider, user) = identity(&command.key);
        let sql = format!(
            "SELECT {COLUMNS} FROM scheduler_user_rates WHERE scope = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5 FOR UPDATE"
        );
        let row = sqlx::query(&sql)
            .bind(scope)
            .bind(namespace)
            .bind(tenant)
            .bind(provider)
            .bind(user)
            .fetch_optional(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let Some(row) = row else {
            return Ok(UserRateOutcome::NotFound);
        };
        let previous = snapshot(&row)?;
        if previous.rate == command.rate {
            return Ok(UserRateOutcome::AlreadyInRequestedState(previous));
        }
        let version: i64 = row.try_get("policy_version").map_err(inconsistent)?;
        let version = version
            .checked_add(1)
            .ok_or(UserRateError::VersionExhausted)?;
        let micros = i64::try_from(command.rate.start_interval().as_micros())
            .map_err(|_| UserRateError::InvalidInterval)?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let last: Option<DateTime<Utc>> = row.try_get("last_start_at").map_err(inconsistent)?;
        let old_next: Option<DateTime<Utc>> =
            row.try_get("next_allowed_at").map_err(inconsistent)?;
        let next = crate::rate_slot::next_slot(now, last, old_next, micros)
            .ok_or(UserRateError::InvalidInterval)?;
        let sql = format!(
            "UPDATE scheduler_user_rates SET start_interval_us = $6, policy_version = $7, next_allowed_at = $8 WHERE scope = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5 RETURNING {COLUMNS}"
        );
        let updated = sqlx::query(&sql)
            .bind(scope)
            .bind(namespace)
            .bind(tenant)
            .bind(provider)
            .bind(user)
            .bind(micros)
            .bind(version)
            .bind(next)
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let current = snapshot(&updated)?;
        if current.rate != command.rate
            || current.version != version as u64
            || current.last_authorized_start_at != previous.last_authorized_start_at
            || current.next_slot_at != Some(next.into())
        {
            return Err(UserRateError::InconsistentState.into());
        }
        sqlx::query("INSERT INTO scheduler_audit (scope, namespace, tenant, provider, effective_user, actor, action, reason, user_rate_scope, previous_user_interval_us, corrected_user_interval_us, previous_user_rate_version, corrected_user_rate_version, previous_user_next_slot_at, corrected_user_next_slot_at, user_rate_last_start_at) VALUES ('user-rate', $1, $2, $3, $4, $5, 'user-rate-changed', $6, $7, $8, $9, $10, $11, $12, $13, $14)")
            .bind(namespace).bind((!tenant.is_empty()).then_some(tenant))
            .bind((!provider.is_empty()).then_some(provider)).bind(user)
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(scope)
            .bind(previous.rate.start_interval().as_micros() as i64).bind(micros)
            .bind(previous.version as i64).bind(version).bind(old_next).bind(next).bind(last)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(UserRateOutcome::Changed(current))
    }
}
impl UserRateRepository for PostgresUserRateRepository {
    fn set_user_rate<'a>(&'a self, command: &'a UserRateCommand) -> UserRateFuture<'a> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.set_inner(command),
                unavailable,
            )
            .await
        })
    }
}
impl UserRateInspectionRepository for PostgresUserRateRepository {
    fn user_rate<'a>(
        &'a self,
        key: &'a UserRateKey,
    ) -> InspectionFuture<'a, Option<UserRateSnapshot>> {
        Box::pin(async move {
            let (scope, namespace, tenant, provider, user) = identity(key);
            let sql = format!(
                "SELECT {COLUMNS} FROM scheduler_user_rates WHERE scope = $1 AND namespace = $2 AND tenant = $3 AND provider = $4 AND effective_user = $5"
            );
            let row = sqlx::query(&sql)
                .bind(scope)
                .bind(namespace)
                .bind(tenant)
                .bind(provider)
                .bind(user)
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| InspectionError::Unavailable)?;
            row.as_ref()
                .map(snapshot)
                .transpose()
                .map_err(|_| InspectionError::InconsistentState)
        })
    }
}
fn snapshot(row: &PgRow) -> Result<UserRateSnapshot, UserRateError> {
    let micros: i64 = row.try_get("start_interval_us").map_err(inconsistent)?;
    let rate = UserRateLimit::new(Duration::from_micros(
        u64::try_from(micros).map_err(inconsistent)?,
    ))
    .map_err(inconsistent)?;
    let version: i64 = row.try_get("policy_version").map_err(inconsistent)?;
    if version <= 0 {
        return Err(UserRateError::InconsistentState);
    }
    let last: Option<DateTime<Utc>> = row.try_get("last_start_at").map_err(inconsistent)?;
    let next: Option<DateTime<Utc>> = row.try_get("next_allowed_at").map_err(inconsistent)?;
    if last.is_some_and(|last| next.is_none_or(|next| last > next)) {
        return Err(UserRateError::InconsistentState);
    }
    Ok(UserRateSnapshot {
        rate,
        version: version as u64,
        last_authorized_start_at: last.map(Into::into),
        next_slot_at: next.map(Into::into),
    })
}
fn unavailable(_: sqlx::Error) -> UserRateError {
    UserRateError::Unavailable
}
fn inconsistent(_: impl std::fmt::Debug) -> UserRateError {
    UserRateError::InconsistentState
}

fn identity(key: &UserRateKey) -> (&str, &str, &str, &str, &str) {
    match key {
        UserRateKey::Provider { partition, user } => (
            "provider",
            partition.namespace.as_str(),
            partition.tenant.as_str(),
            partition.provider.as_str(),
            user.as_str(),
        ),
        UserRateKey::Tenant {
            namespace,
            tenant,
            user,
        } => (
            "tenant",
            namespace.as_str(),
            tenant.as_str(),
            "",
            user.as_str(),
        ),
        UserRateKey::Namespace { namespace, user } => {
            ("namespace", namespace.as_str(), "", "", user.as_str())
        }
    }
}
