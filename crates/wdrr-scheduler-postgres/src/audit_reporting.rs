//! Reporting metadata is independent of scheduling locks and execution authority.
use sqlx::{PgPool, Row, postgres::PgRow};
use wdrr_scheduler_core::{
    AuditBackfillLimit, AuditBackfillReport, AuditExportError, AuditExportIdentity, AuditId,
    AuditReportingCommand, AuditReportingFuture, AuditReportingOutcome, AuditReportingRepository,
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
        let state = sqlx::query("SELECT source_id, destination_id FROM scheduler_audit_reporting_state WHERE singleton FOR UPDATE")
            .fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?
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
            .execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        sqlx::query("INSERT INTO scheduler_audit (scope,actor,action,reason,reporting_source_id,reporting_destination_id) VALUES ('global',$1,'audit-reporting-configured',$2,$3,$4)")
            .bind(command.actor.as_str()).bind(command.reason.as_str())
            .bind(command.identity.source.as_str()).bind(command.identity.destination.as_str())
            .execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        tx.commit().await.map_err(TransactionFailure::Storage)?;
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
        let state = sqlx::query("SELECT source_id,destination_id,backfill_after_audit_id,backfill_through_audit_id,backfill_complete FROM scheduler_audit_reporting_state WHERE singleton FOR UPDATE")
            .fetch_optional(&mut *tx).await.map_err(TransactionFailure::Storage)?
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
            .fetch_all(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        let complete = ids.len() <= usize::from(limit.get());
        ids.truncate(usize::from(limit.get()));
        let examined = ids.len() as u16;
        let after = if complete {
            through
        } else {
            *ids.last().ok_or(AuditExportError::InconsistentState)?
        };
        let enqueued = sqlx::query("INSERT INTO scheduler_audit_reporting_deliveries(audit_id) SELECT unnest($1::bigint[]) ON CONFLICT(audit_id) DO NOTHING")
            .bind(&ids).execute(&mut *tx).await.map_err(TransactionFailure::Storage)?.rows_affected();
        let enqueued = u16::try_from(enqueued).map_err(inconsistent)?;
        if enqueued > examined {
            return Err(AuditExportError::InconsistentState.into());
        }
        sqlx::query("UPDATE scheduler_audit_reporting_state SET backfill_after_audit_id=$1,backfill_complete=$2 WHERE singleton")
            .bind(after).bind(complete).execute(&mut *tx).await.map_err(TransactionFailure::Storage)?;
        tx.commit().await.map_err(TransactionFailure::Storage)?;
        Ok(AuditBackfillReport {
            examined,
            enqueued,
            after: cursor(after)?,
            through: cursor(through)?,
            complete,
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
