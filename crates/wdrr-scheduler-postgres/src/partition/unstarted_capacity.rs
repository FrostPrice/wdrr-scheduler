use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::num::NonZeroU32;
use wdrr_scheduler_core::{
    InspectionError, InspectionFuture, PartitionKey, UnstartedCapacityCommand,
    UnstartedCapacityError as Error, UnstartedCapacityFuture,
    UnstartedCapacityInspectionRepository, UnstartedCapacityOutcome as Outcome,
    UnstartedCapacityRepository, UnstartedCapacitySnapshot as Snapshot,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

const COLUMNS: &str =
    "max_in_flight, max_unstarted, in_flight, unstarted, unstarted_capacity_version";

#[derive(Clone)]
pub struct PostgresUnstartedCapacityRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}
impl PostgresUnstartedCapacityRepository {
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
        command: &UnstartedCapacityCommand,
    ) -> Result<Outcome, TransactionFailure<Error>> {
        let maximum =
            i32::try_from(command.max_unstarted.get()).map_err(|_| Error::InvalidLimit)?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::set_locked(&mut tx, command, maximum).await;
        if matches!(&result, Ok(Outcome::Changed(_))) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn set_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &UnstartedCapacityCommand,
        maximum: i32,
    ) -> Result<Outcome, TransactionFailure<Error>> {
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
            return Ok(Outcome::NotFound);
        };
        let previous = snapshot(&row)?;
        if command.max_unstarted > previous.max_in_flight {
            return Ok(Outcome::AboveProviderConcurrency {
                maximum: previous.max_in_flight,
            });
        }
        if command.max_unstarted.get() < previous.unstarted {
            return Ok(Outcome::BelowCurrentReservations {
                unstarted: previous.unstarted,
            });
        }
        if command.max_unstarted == previous.max_unstarted {
            return Ok(Outcome::AlreadyInRequestedState(previous));
        }
        let version = i64::try_from(previous.version)
            .map_err(inconsistent)?
            .checked_add(1)
            .ok_or(Error::VersionExhausted)?;
        let sql = format!(
            "UPDATE scheduler_partitions SET max_unstarted = $4, unstarted_capacity_version = $5 WHERE namespace = $1 AND tenant = $2 AND provider = $3 RETURNING {COLUMNS}"
        );
        let row = sqlx::query(&sql)
            .bind(key.namespace.as_str())
            .bind(key.tenant.as_str())
            .bind(key.provider.as_str())
            .bind(maximum)
            .bind(version)
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let current = snapshot(&row)?;
        sqlx::query("INSERT INTO scheduler_audit (namespace, tenant, provider, actor, action, reason, previous_unstarted_capacity, corrected_unstarted_capacity, previous_unstarted_capacity_version, corrected_unstarted_capacity_version) VALUES ($1, $2, $3, $4, 'unstarted-capacity-changed', $5, $6, $7, $8, $9)")
            .bind(key.namespace.as_str()).bind(key.tenant.as_str()).bind(key.provider.as_str())
            .bind(command.actor.as_str()).bind(command.reason.as_str()).bind(i64::from(previous.max_unstarted.get()))
            .bind(i64::from(maximum)).bind(previous.version as i64).bind(version)
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(Outcome::Changed(current))
    }
}
impl UnstartedCapacityRepository for PostgresUnstartedCapacityRepository {
    fn set_unstarted_capacity<'a>(
        &'a self,
        command: &'a UnstartedCapacityCommand,
    ) -> UnstartedCapacityFuture<'a> {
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
impl UnstartedCapacityInspectionRepository for PostgresUnstartedCapacityRepository {
    fn unstarted_capacity<'a>(
        &'a self,
        key: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<Snapshot>> {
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
fn snapshot(row: &PgRow) -> Result<Snapshot, Error> {
    let count = |name| -> Result<u32, Error> {
        u32::try_from(row.try_get::<i32, _>(name).map_err(inconsistent)?).map_err(inconsistent)
    };
    let max_in_flight = NonZeroU32::new(count("max_in_flight")?).ok_or(Error::InconsistentState)?;
    let max_unstarted = NonZeroU32::new(count("max_unstarted")?).ok_or(Error::InconsistentState)?;
    let in_flight = count("in_flight")?;
    let unstarted = count("unstarted")?;
    let version = u64::try_from(
        row.try_get::<i64, _>("unstarted_capacity_version")
            .map_err(inconsistent)?,
    )
    .map_err(inconsistent)?;
    if version == 0
        || max_unstarted > max_in_flight
        || unstarted > max_unstarted.get()
        || unstarted > in_flight
    {
        return Err(Error::InconsistentState);
    }
    Ok(Snapshot {
        max_in_flight,
        max_unstarted,
        in_flight,
        unstarted,
        version,
    })
}
fn unavailable(_: sqlx::Error) -> Error {
    Error::Unavailable
}
fn inconsistent(_: impl std::fmt::Debug) -> Error {
    Error::InconsistentState
}
