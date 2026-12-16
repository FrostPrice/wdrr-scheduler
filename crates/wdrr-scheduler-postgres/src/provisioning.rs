//! Create-only partition policy provisioning with a durable audit record.

use std::error::Error;
use std::fmt::{self, Display};

use crate::{
    timestamp::checked_add_micros as slot_after,
    transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction},
};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    DisplayAlias, PartitionKey, ProviderLimits, SchedulerConfig, UserRateLimit, Weight,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionError {
    Invalid(&'static str),
    ConflictingPartition,
    ConflictingCapacity,
    Unavailable,
}

impl Display for ProvisionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(field) => write!(f, "invalid {field}"),
            Self::ConflictingPartition => f.write_str("partition already has a different policy"),
            Self::ConflictingCapacity => {
                f.write_str("global capacity already has a different limit")
            }
            Self::Unavailable => f.write_str("PostgreSQL provisioning unavailable"),
        }
    }
}

impl Error for ProvisionError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionOutcome {
    Created,
    AlreadyPresent,
}

/// All operator-selected values needed for one partition's initial policy.
/// No deployment defaults are chosen by the adapter.
#[derive(Debug, Clone)]
pub struct PartitionProvision {
    key: PartitionKey,
    display_alias: Option<DisplayAlias>,
    default_weight: Weight,
    scheduler: SchedulerConfig,
    user_rate: UserRateLimit,
    provider: ProviderLimits,
    max_pending: i64,
    max_user_pending: i64,
    max_unstarted: i32,
}

impl PartitionProvision {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        key: PartitionKey,
        default_weight: Weight,
        scheduler: SchedulerConfig,
        user_rate: UserRateLimit,
        provider: ProviderLimits,
        max_pending: u64,
        max_user_pending: u64,
        max_unstarted: u32,
    ) -> Result<Self, ProvisionError> {
        let wdr = scheduler.wdr;
        wdr.quantum_for(default_weight)
            .map_err(|_| ProvisionError::Invalid("default weight"))?;
        for (field, value) in [
            ("default weight", default_weight.get()),
            ("base quantum", wdr.base_quantum()),
            ("maximum weight", wdr.max_weight()),
            ("maximum job cost", wdr.max_job_cost()),
            ("provider concurrency", provider.max_in_flight()),
        ] {
            i32::try_from(value).map_err(|_| ProvisionError::Invalid(field))?;
        }
        let max_pending = positive_i64(max_pending, "partition pending capacity")?;
        let max_user_pending = positive_i64(max_user_pending, "user pending capacity")?;
        let max_unstarted = i32::try_from(max_unstarted)
            .map_err(|_| ProvisionError::Invalid("unstarted capacity"))?;
        if max_unstarted == 0 || max_unstarted as u32 > provider.max_in_flight() {
            return Err(ProvisionError::Invalid("unstarted capacity"));
        }
        Ok(Self {
            key,
            display_alias: None,
            default_weight,
            scheduler,
            user_rate,
            provider,
            max_pending,
            max_user_pending,
            max_unstarted,
        })
    }

    /// Set the optional display alias stored with a newly provisioned partition.
    pub fn with_display_alias(mut self, alias: DisplayAlias) -> Self {
        self.display_alias = Some(alias);
        self
    }

    pub fn key(&self) -> &PartitionKey {
        &self.key
    }
}

fn positive_i64(value: u64, field: &'static str) -> Result<i64, ProvisionError> {
    let value = i64::try_from(value).map_err(|_| ProvisionError::Invalid(field))?;
    if value == 0 {
        return Err(ProvisionError::Invalid(field));
    }
    Ok(value)
}

pub(crate) fn validate_actor(actor: &str) -> Result<(), ProvisionError> {
    if actor.is_empty() || actor.len() > 255 || actor.contains('\0') {
        return Err(ProvisionError::Invalid("audit actor"));
    }
    Ok(())
}

/// Inserts one immutable initial policy. Both intervals must yield exportable
/// start slots when PostgreSQL inserts the partition. Existing state and policy are never
/// overwritten; a matching retry returns `AlreadyPresent` without an audit row.
#[derive(Clone)]
pub struct PostgresPartitionProvisioner {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresPartitionProvisioner {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry confirmed creation aborts, retaining create-only conflict semantics.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    pub async fn provision(
        &self,
        policy: &PartitionProvision,
        actor: &str,
    ) -> Result<ProvisionOutcome, ProvisionError> {
        validate_actor(actor)?;
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.provision_inner(policy, actor),
            |_| ProvisionError::Unavailable,
        )
        .await
    }

    async fn provision_inner(
        &self,
        policy: &PartitionProvision,
        actor: &str,
    ) -> Result<ProvisionOutcome, TransactionFailure<ProvisionError>> {
        let key = policy.key();
        let wdr = policy.scheduler.wdr;
        let user_rate_scope = match policy.scheduler.user_rate_scope {
            wdrr_scheduler_core::UserRateScope::ProviderOnly => "provider",
            wdrr_scheduler_core::UserRateScope::TenantGlobal => "tenant",
            wdrr_scheduler_core::UserRateScope::NamespaceGlobal => "namespace",
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let user_us = policy.user_rate.start_interval().as_micros() as i64;
        let provider_us = policy.provider.start_interval().as_micros() as i64;
        let inserted_at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
             user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
             max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
             provider_start_interval_us, max_in_flight, max_unstarted, display_alias) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) \
             ON CONFLICT (namespace, tenant, provider) DO NOTHING RETURNING clock_timestamp()",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(policy.default_weight.get() as i32)
        .bind(user_rate_scope)
        .bind(user_us)
        .bind(wdr.base_quantum() as i32)
        .bind(wdr.max_weight() as i32)
        .bind(wdr.max_job_cost() as i32)
        .bind(wdr.max_deficit() as i64)
        .bind(policy.scheduler.max_inline_payload_bytes() as i64)
        .bind(policy.max_pending)
        .bind(policy.max_user_pending)
        .bind(provider_us)
        .bind(policy.provider.max_in_flight() as i32)
        .bind(policy.max_unstarted)
        .bind(policy.display_alias.as_ref().map(DisplayAlias::as_str))
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;

        if let Some(now) = inserted_at {
            // The default is create-only. A new user's rate row does not
            // exist until the first start, so a setter cannot repair it.
            for (interval, field) in [
                (user_us, "user start interval"),
                (provider_us, "provider start interval"),
            ] {
                if slot_after(now, interval).is_none() {
                    tx.rollback().await.map_err(TransactionFailure::Storage)?;
                    return Err(ProvisionError::Invalid(field).into());
                }
            }
            sqlx::query(
                "INSERT INTO scheduler_audit \
                 (namespace, tenant, provider, actor, action) \
                 VALUES ($1, $2, $3, $4, 'partition-provisioned')",
            )
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
            .bind(actor)
            .execute(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            tx.commit().await.map_err(TransactionFailure::Storage)?;
            return Ok(ProvisionOutcome::Created);
        }

        let row = sqlx::query(
            "SELECT default_weight, user_rate_scope, user_start_interval_us, base_quantum, \
             max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, \
             max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, display_alias \
             FROM scheduler_partitions WHERE namespace = $1 AND tenant = $2 AND provider = $3",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let matches = policy.display_alias.as_ref().is_none_or(|alias| {
            row.get::<Option<&str>, _>("display_alias") == Some(alias.as_str())
        }) && row.get::<i32, _>("default_weight")
            == policy.default_weight.get() as i32
            && row.get::<String, _>("user_rate_scope") == user_rate_scope
            && row.get::<i64, _>("user_start_interval_us") == user_us
            && row.get::<i32, _>("base_quantum") == wdr.base_quantum() as i32
            && row.get::<i32, _>("max_weight") == wdr.max_weight() as i32
            && row.get::<i32, _>("max_job_cost") == wdr.max_job_cost() as i32
            && row.get::<i64, _>("max_deficit") == wdr.max_deficit() as i64
            && row.get::<i64, _>("max_inline_payload_bytes")
                == policy.scheduler.max_inline_payload_bytes() as i64
            && row.get::<i64, _>("max_pending") == policy.max_pending
            && row.get::<i64, _>("max_user_pending") == policy.max_user_pending
            && row.get::<i64, _>("provider_start_interval_us") == provider_us
            && row.get::<i32, _>("max_in_flight") == policy.provider.max_in_flight() as i32
            && row.get::<i32, _>("max_unstarted") == policy.max_unstarted;
        if matches {
            Ok(ProvisionOutcome::AlreadyPresent)
        } else {
            Err(ProvisionError::ConflictingPartition.into())
        }
    }
}
