//! Reporting metadata is independent of scheduling locks and execution authority.
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};
use std::num::NonZeroU16;
use wdrr_scheduler_core::{
    AuditAcknowledgement, AuditBackfillLimit, AuditBackfillReport, AuditDelivery, AuditExportError,
    AuditExportIdentity, AuditExportLease, AuditExportRepository, AuditGeneration, AuditId,
    AuditReceipt, AuditRecord, AuditRecordLimit, AuditReportingCommand, AuditReportingFuture,
    AuditReportingOutcome, AuditReportingRepository,
};

use crate::transaction_retry::{TransactionFailure, TransactionRetryPolicy, retry_transaction};

#[derive(Clone)]
pub struct PostgresAuditReportingRepository {
    pool: PgPool,
    transaction_retry: Option<TransactionRetryPolicy>,
}

impl PostgresAuditReportingRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            transaction_retry: None,
        }
    }

    /// Retry only confirmed transaction aborts with the original command/identity.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            pool,
            transaction_retry: Some(policy),
        }
    }

    async fn configure_inner(
        &self,
        command: &AuditReportingCommand,
    ) -> Result<AuditReportingOutcome, TransactionFailure<AuditExportError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::configure_locked(&mut tx, command).await;
        if matches!(&result, Ok(AuditReportingOutcome::Configured)) {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn configure_locked(
        tx: &mut Transaction<'_, Postgres>,
        command: &AuditReportingCommand,
    ) -> Result<AuditReportingOutcome, TransactionFailure<AuditExportError>> {
        let state = sqlx::query("SELECT source_id, destination_id FROM scheduler_audit_reporting_state WHERE singleton FOR UPDATE")
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?
            .ok_or(AuditExportError::InconsistentState)?;
        match check_identity(&state, &command.identity) {
            Ok(()) => return Ok(AuditReportingOutcome::AlreadyConfigured),
            Err(AuditExportError::IdentityMismatch) => {
                return Ok(AuditReportingOutcome::IdentityConflict);
            }
            Err(AuditExportError::NotConfigured) => (),
            Err(error) => return Err(error.into()),
        }
        sqlx::query("UPDATE scheduler_audit_reporting_state SET source_id=$1,destination_id=$2 WHERE singleton")
            .bind(command.identity.source.as_str()).bind(command.identity.destination.as_str())
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        sqlx::query("INSERT INTO scheduler_audit (scope,actor,action,reason,reporting_source_id,reporting_destination_id) VALUES ('global',$1,'audit-reporting-configured',$2,$3,$4)")
            .bind(command.actor.as_str()).bind(command.reason.as_str())
            .bind(command.identity.source.as_str()).bind(command.identity.destination.as_str())
            .execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(AuditReportingOutcome::Configured)
    }

    /// Enqueue one bounded prefix of migration-frozen history. This never scans
    /// a live greatest-ID watermark and never acknowledges delivery to a sink.
    pub async fn backfill(
        &self,
        identity: &AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> Result<AuditBackfillReport, AuditExportError> {
        retry_transaction(
            self.transaction_retry.as_ref(),
            || self.backfill_inner(identity, limit),
            unavailable,
        )
        .await
    }

    async fn backfill_inner(
        &self,
        identity: &AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> Result<AuditBackfillReport, TransactionFailure<AuditExportError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let result = Self::backfill_locked(&mut tx, identity, limit).await;
        if result.is_ok() {
            tx.commit().await.map_err(TransactionFailure::Storage)?;
        } else {
            tx.rollback().await.map_err(unavailable)?;
        }
        result
    }

    async fn backfill_locked(
        tx: &mut Transaction<'_, Postgres>,
        identity: &AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> Result<AuditBackfillReport, TransactionFailure<AuditExportError>> {
        let state = sqlx::query("SELECT source_id,destination_id,backfill_after_audit_id,backfill_through_audit_id,backfill_complete FROM scheduler_audit_reporting_state WHERE singleton FOR UPDATE")
            .fetch_optional(&mut **tx).await.map_err(TransactionFailure::Storage)?
            .ok_or(AuditExportError::InconsistentState)?;
        check_identity(&state, identity)?;
        let after: i64 = state
            .try_get("backfill_after_audit_id")
            .map_err(inconsistent)?;
        let through: i64 = state
            .try_get("backfill_through_audit_id")
            .map_err(inconsistent)?;
        let complete: bool = state.try_get("backfill_complete").map_err(inconsistent)?;
        if after < 0 || through < after || (complete && after != through) {
            return Err(AuditExportError::InconsistentState.into());
        }
        if complete {
            return Ok(AuditBackfillReport {
                examined: 0,
                enqueued: 0,
                after: cursor(after)?,
                through: cursor(through)?,
                complete,
            });
        }
        let mut ids: Vec<i64> = sqlx::query_scalar("SELECT audit_id FROM scheduler_audit WHERE audit_id>$1 AND audit_id<=$2 ORDER BY audit_id LIMIT $3")
            .bind(after).bind(through).bind(i64::from(limit.get())+1)
            .fetch_all(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        let complete = ids.len() <= usize::from(limit.get());
        ids.truncate(usize::from(limit.get()));
        let examined = ids.len() as u16;
        let after = if complete {
            through
        } else {
            *ids.last().ok_or(AuditExportError::InconsistentState)?
        };
        let enqueued = sqlx::query("INSERT INTO scheduler_audit_reporting_deliveries(audit_id) SELECT unnest($1::bigint[]) ON CONFLICT(audit_id) DO NOTHING")
            .bind(&ids).execute(&mut **tx).await.map_err(TransactionFailure::Storage)?.rows_affected();
        let enqueued = u16::try_from(enqueued).map_err(inconsistent)?;
        if enqueued > examined {
            return Err(AuditExportError::InconsistentState.into());
        }
        sqlx::query("UPDATE scheduler_audit_reporting_state SET backfill_after_audit_id=$1,backfill_complete=$2 WHERE singleton")
            .bind(after).bind(complete).execute(&mut **tx).await.map_err(TransactionFailure::Storage)?;
        Ok(AuditBackfillReport {
            examined,
            enqueued,
            after: cursor(after)?,
            through: cursor(through)?,
            complete,
        })
    }

    async fn claim_inner(
        &self,
        identity: &AuditExportIdentity,
        lease: AuditExportLease,
        limit: AuditRecordLimit,
    ) -> Result<Option<AuditDelivery>, TransactionFailure<AuditExportError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let state = sqlx::query(
            "SELECT source_id,destination_id FROM scheduler_audit_reporting_state WHERE singleton",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or(AuditExportError::InconsistentState)?;
        check_identity(&state, identity)?;
        let id: Option<i64> = sqlx::query_scalar(
            "SELECT audit_id FROM scheduler_audit_reporting_deliveries \
             WHERE published_at IS NULL AND generation < 9223372036854775807 \
             AND COALESCE(lease_expires_at, enqueued_at) <= statement_timestamp() \
             ORDER BY COALESCE(lease_expires_at, enqueued_at), audit_id \
             FOR UPDATE SKIP LOCKED LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(id) = id else {
            return Ok(None);
        };
        let row = sqlx::query(include_str!("audit_reporting/sql/record_v1.sql"))
            .bind(id)
            .bind(limit.get() as i64)
            .fetch_optional(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        let record = match decode_record(id, row, limit) {
            Ok(record) => record,
            Err(error) => {
                // A subsequent claim uses SKIP LOCKED and must see the refused
                // record even if this connection has not returned to the pool.
                tx.rollback().await.map_err(TransactionFailure::Storage)?;
                return Err(error.into());
            }
        };
        let audit_id = record.id();
        // Install the lease after serialization; no application call occurs in
        // this transaction. The byte-cap refusal above changes no receipt.
        let receipt = sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET generation=generation+1,lease_expires_at=clock_timestamp()+$2::bigint*interval '1 microsecond' WHERE audit_id=$1 RETURNING generation,lease_expires_at")
            .bind(id).bind(lease.duration().as_micros() as i64)
            .fetch_one(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        let generation: i64 = receipt.try_get("generation").map_err(inconsistent)?;
        let generation = AuditGeneration::new(u64::try_from(generation).map_err(inconsistent)?)
            .map_err(inconsistent)?;
        let expires: DateTime<Utc> = receipt.try_get("lease_expires_at").map_err(inconsistent)?;
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(Some(AuditDelivery {
            record,
            receipt: AuditReceipt {
                audit_id,
                generation,
            },
            lease_expires_at: expires.into(),
        }))
    }

    async fn acknowledge_inner(
        &self,
        identity: &AuditExportIdentity,
        receipt: &AuditReceipt,
    ) -> Result<AuditAcknowledgement, TransactionFailure<AuditExportError>> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(TransactionFailure::Storage)?;
        let state = sqlx::query(
            "SELECT source_id,destination_id FROM scheduler_audit_reporting_state WHERE singleton",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .ok_or(AuditExportError::InconsistentState)?;
        check_identity(&state, identity)?;
        let id = receipt.audit_id.get() as i64;
        let generation = receipt.generation.get() as i64;
        let current = sqlx::query(
            "SELECT 1 FROM scheduler_audit_reporting_deliveries \
             WHERE audit_id=$1 AND generation=$2 AND published_at IS NULL \
             AND lease_expires_at > clock_timestamp() FOR UPDATE",
        )
        .bind(id)
        .bind(generation)
        .fetch_optional(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        if current.is_none() {
            // A concurrent acknowledgement may have won the lock. Read the
            // committed receipt without locking a newer generation.
            let acknowledged: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM scheduler_audit_reporting_deliveries \
                 WHERE audit_id=$1 AND generation=$2 AND published_at IS NOT NULL)",
            )
            .bind(id)
            .bind(generation)
            .fetch_one(&mut *tx)
            .await
            .map_err(TransactionFailure::Storage)?;
            tx.commit().await.map_err(TransactionFailure::Storage)?;
            return Ok(if acknowledged {
                AuditAcknowledgement::AlreadyAcknowledged
            } else {
                AuditAcknowledgement::Stale
            });
        }
        // A lock wait can consume the remaining lease time.
        let changed = sqlx::query(
            "UPDATE scheduler_audit_reporting_deliveries \
             SET published_at=clock_timestamp(), lease_expires_at=NULL \
             WHERE audit_id=$1 AND generation=$2 AND published_at IS NULL \
             AND lease_expires_at > clock_timestamp()",
        )
        .bind(id)
        .bind(generation)
        .execute(&mut *tx)
        .await
        .map_err(TransactionFailure::Storage)?
        .rows_affected();
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(if changed == 1 {
            AuditAcknowledgement::Acknowledged
        } else {
            AuditAcknowledgement::Stale
        })
    }
}

impl AuditExportRepository for PostgresAuditReportingRepository {
    fn backfill<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> AuditReportingFuture<'a, AuditBackfillReport> {
        Box::pin(PostgresAuditReportingRepository::backfill(
            self, identity, limit,
        ))
    }
    fn claim<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        lease: AuditExportLease,
        limit: AuditRecordLimit,
    ) -> AuditReportingFuture<'a, Option<AuditDelivery>> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.claim_inner(identity, lease, limit),
                unavailable,
            )
            .await
        })
    }
    fn acknowledge<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        receipt: &'a AuditReceipt,
    ) -> AuditReportingFuture<'a, AuditAcknowledgement> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.acknowledge_inner(identity, receipt),
                unavailable,
            )
            .await
        })
    }
}

impl AuditReportingRepository for PostgresAuditReportingRepository {
    fn configure<'a>(
        &'a self,
        command: &'a AuditReportingCommand,
    ) -> AuditReportingFuture<'a, AuditReportingOutcome> {
        Box::pin(async move {
            retry_transaction(
                self.transaction_retry.as_ref(),
                || self.configure_inner(command),
                unavailable,
            )
            .await
        })
    }
}

fn decode_record(
    id: i64,
    row: Option<PgRow>,
    limit: AuditRecordLimit,
) -> Result<AuditRecord, AuditExportError> {
    let row = row.ok_or(AuditExportError::InconsistentState)?;
    let audit_id = cursor(id)?.ok_or(AuditExportError::InconsistentState)?;
    if !row.try_get::<bool, _>("valid").map_err(inconsistent)? {
        return Err(AuditExportError::InconsistentState);
    }
    let bytes: i64 = row.try_get("body_bytes").map_err(inconsistent)?;
    if bytes > limit.get() as i64 {
        return Err(AuditExportError::RecordTooLarge { audit_id });
    }
    let body: String = row.try_get("body").map_err(inconsistent)?;
    if bytes < 1 || bytes as usize != body.len() {
        return Err(AuditExportError::InconsistentState);
    }
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(inconsistent)?;
    AuditRecord::new(
        audit_id,
        created_at.into(),
        NonZeroU16::new(1).unwrap(),
        body.into_bytes(),
        limit,
    )
    .map_err(inconsistent)
}

fn check_identity(row: &PgRow, identity: &AuditExportIdentity) -> Result<(), AuditExportError> {
    let source: Option<String> = row.try_get("source_id").map_err(inconsistent)?;
    let destination: Option<String> = row.try_get("destination_id").map_err(inconsistent)?;
    match (source, destination) {
        (None, None) => Err(AuditExportError::NotConfigured),
        (Some(source), Some(destination))
            if source == identity.source.as_str()
                && destination == identity.destination.as_str() =>
        {
            Ok(())
        }
        (Some(_), Some(_)) => Err(AuditExportError::IdentityMismatch),
        _ => Err(AuditExportError::InconsistentState),
    }
}
fn cursor(value: i64) -> Result<Option<AuditId>, AuditExportError> {
    if value == 0 {
        return Ok(None);
    }
    AuditId::new(u64::try_from(value).map_err(inconsistent)?)
        .map(Some)
        .map_err(inconsistent)
}
fn inconsistent<E>(_: E) -> AuditExportError {
    AuditExportError::InconsistentState
}
fn unavailable(_: sqlx::Error) -> AuditExportError {
    AuditExportError::Unavailable
}
