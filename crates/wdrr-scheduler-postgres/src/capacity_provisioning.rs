//! Create-only global pending-capacity provisioning.

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

use sqlx::PgPool;

use crate::provisioning::{ProvisionError, ProvisionOutcome, validate_actor};

/// Explicit, database-representable global pending limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GlobalCapacityProvision {
    max_pending: i64,
}

impl GlobalCapacityProvision {
    pub fn new(max_pending: u64) -> Result<Self, ProvisionError> {
        let max_pending = i64::try_from(max_pending)
            .map_err(|_| ProvisionError::Invalid("global pending capacity"))?;
        if max_pending == 0 {
            return Err(ProvisionError::Invalid("global pending capacity"));
        }
        Ok(Self { max_pending })
    }

    pub fn max_pending(self) -> u64 {
        self.max_pending as u64
    }
}

/// Creates the singleton limit and a global audit record in one transaction.
#[derive(Clone)]
pub struct PostgresCapacityProvisioner {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresCapacityProvisioner {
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
        capacity: GlobalCapacityProvision,
        actor: &str,
    ) -> Result<ProvisionOutcome, ProvisionError> {
        validate_actor(actor)?;
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.provision_inner(capacity, actor),
            |_| ProvisionError::Unavailable,
        )
        .await
    }

    async fn provision_inner(
        &self,
        capacity: GlobalCapacityProvision,
        actor: &str,
    ) -> Result<ProvisionOutcome, TransactionFailure<ProvisionError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let inserted: Option<bool> = sqlx::query_scalar(
            "INSERT INTO scheduler_capacity (max_pending) VALUES ($1) \
             ON CONFLICT (singleton) DO NOTHING RETURNING true",
        )
        .bind(capacity.max_pending)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;

        if inserted.is_some() {
            sqlx::query(
                "INSERT INTO scheduler_audit (scope, actor, action) \
                 VALUES ('global', $1, 'capacity-provisioned')",
            )
            .bind(actor)
            .execute(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            tx.commit().await.map_err(TransactionFailure::Storage)?;
            return Ok(ProvisionOutcome::Created);
        }

        let stored: i64 =
            sqlx::query_scalar("SELECT max_pending FROM scheduler_capacity WHERE singleton = true")
                .fetch_one(&mut *tx)
                .await
                .map_err(TransactionFailure::Storage)?;
        if stored == capacity.max_pending {
            Ok(ProvisionOutcome::AlreadyPresent)
        } else {
            Err(ProvisionError::ConflictingCapacity.into())
        }
    }
}
