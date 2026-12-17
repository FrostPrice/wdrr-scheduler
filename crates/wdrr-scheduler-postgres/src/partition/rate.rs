use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::time::Duration;
use wdrr_scheduler_core::{
    InspectionError, InspectionFuture, PartitionKey, ProviderRateCommand, ProviderRateError,
    ProviderRateFuture, ProviderRateInspectionRepository, ProviderRateLimit, ProviderRateOutcome,
    ProviderRateRepository, ProviderRateSnapshot,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

const COLUMNS: &str = "provider_start_interval_us, provider_rate_version, provider_last_start_at, provider_next_slot_at";
#[derive(Clone)]
pub struct PostgresProviderRateRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresProviderRateRepository {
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
        command: &ProviderRateCommand,
    ) -> Result<ProviderRateOutcome, TransactionFailure<ProviderRateError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_locked(&mut tx, command).await;
        if matches!(&result, Ok(ProviderRateOutcome::Changed(_))) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn set_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &ProviderRateCommand,
    ) -> Result<ProviderRateOutcome, TransactionFailure<ProviderRateError>> {
        let key = &command.partition;
        let sql = format!(
            "SELECT {COLUMNS} FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3 FOR UPDATE"
        );
        let row = sqlx::query(&sql)
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
            .fetch_optional(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let Some(row) = row else {
            return Ok(ProviderRateOutcome::NotFound);
        };
        let previous = snapshot(&row)?;
        if previous.rate == command.rate {
            return Ok(ProviderRateOutcome::AlreadyInRequestedState(previous));
        }
        let version: i64 = row.try_get("provider_rate_version").map_err(inconsistent)?;
        let version = version
            .checked_add(1)
            .ok_or(ProviderRateError::VersionExhausted)?;
        let micros = i64::try_from(command.rate.start_interval().as_micros())
            .map_err(|_| ProviderRateError::InvalidInterval)?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let last: Option<DateTime<Utc>> = row
            .try_get("provider_last_start_at")
            .map_err(inconsistent)?;
        let old_next: Option<DateTime<Utc>> =
            row.try_get("provider_next_slot_at").map_err(inconsistent)?;
        let next = crate::rate_slot::next_slot(now, last, old_next, micros)
            .ok_or(ProviderRateError::InvalidInterval)?;
        let sql = format!(
            "UPDATE scheduler_partitions SET provider_start_interval_us = $4, provider_rate_version = $5, provider_next_slot_at = $6 WHERE namespace = $1 AND tenant = $2 AND provider = $3 RETURNING {COLUMNS}"
        );
        let updated = sqlx::query(&sql)
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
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
            return Err(ProviderRateError::InconsistentState.into());
        }
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_provider_interval_us, corrected_provider_interval_us, previous_provider_rate_version, corrected_provider_rate_version, previous_provider_next_slot_at, corrected_provider_next_slot_at, provider_rate_last_start_at) VALUES ($1, $2, $3, $4, 'provider-rate-changed', $5, $6, $7, $8, $9, $10, $11, $12)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str())
            .bind(previous.rate.start_interval().as_micros() as i64).bind(micros)
            .bind(previous.version as i64).bind(version).bind(old_next).bind(next).bind(last)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(ProviderRateOutcome::Changed(current))
    }
}
impl ProviderRateRepository for PostgresProviderRateRepository {
    fn set_provider_rate<'a>(&'a self, command: &'a ProviderRateCommand) -> ProviderRateFuture<'a> {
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
impl ProviderRateInspectionRepository for PostgresProviderRateRepository {
    fn provider_rate<'a>(
        &'a self,
        key: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<ProviderRateSnapshot>> {
        Box::pin(async move {
            let sql = format!(
                "SELECT {COLUMNS} FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3"
            );
            let row = sqlx::query(&sql)
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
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
fn snapshot(row: &PgRow) -> Result<ProviderRateSnapshot, ProviderRateError> {
    let micros: i64 = row
        .try_get("provider_start_interval_us")
        .map_err(inconsistent)?;
    let rate = ProviderRateLimit::new(Duration::from_micros(
        u64::try_from(micros).map_err(inconsistent)?,
    ))
    .map_err(inconsistent)?;
    let version: i64 = row.try_get("provider_rate_version").map_err(inconsistent)?;
    if version <= 0 {
        return Err(ProviderRateError::InconsistentState);
    }
    let last: Option<DateTime<Utc>> = row
        .try_get("provider_last_start_at")
        .map_err(inconsistent)?;
    let next: Option<DateTime<Utc>> = row.try_get("provider_next_slot_at").map_err(inconsistent)?;
    if last.is_some_and(|last| next.is_none_or(|next| last > next)) {
        return Err(ProviderRateError::InconsistentState);
    }
    Ok(ProviderRateSnapshot {
        rate,
        version: version as u64,
        last_authorized_start_at: last.map(Into::into),
        next_slot_at: next.map(Into::into),
    })
}
fn unavailable(_: sqlx::Error) -> ProviderRateError {
    ProviderRateError::Unavailable
}
fn inconsistent(_: impl std::fmt::Debug) -> ProviderRateError {
    ProviderRateError::InconsistentState
}
