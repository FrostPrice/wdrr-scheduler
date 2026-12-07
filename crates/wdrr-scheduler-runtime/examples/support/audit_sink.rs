//! Application example, not a scheduler-selected reporting backend.
use sqlx::PgPool;
use std::time::{SystemTime, UNIX_EPOCH};
use wdrr_scheduler_core::{
    AuditExportIdentity, AuditRecord, AuditSink, AuditSinkError, AuditSinkFuture,
};

/// Run explicitly with an application schema-owner credential before starting
/// exporters. Production applications own migration history and read permissions.
pub async fn initialize(pool: &PgPool) -> Result<(), AuditSinkError> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS application_audit_records (
        source_id text NOT NULL CHECK (octet_length(source_id) BETWEEN 1 AND 255),
        audit_id bigint NOT NULL CHECK (audit_id > 0),
        schema_version integer NOT NULL CHECK (schema_version BETWEEN 1 AND 65535),
        created_at_unix_us bigint NOT NULL,
        body bytea NOT NULL CHECK (octet_length(body) BETWEEN 1 AND 1048576),
        PRIMARY KEY (source_id, audit_id)
    )",
    )
    .execute(pool)
    .await
    .map_err(|_| AuditSinkError::Unavailable)?;
    Ok(())
}

#[derive(Clone)]
pub struct PostgresAuditSink {
    pool: PgPool,
    identity: AuditExportIdentity,
}
impl PostgresAuditSink {
    pub fn new(pool: PgPool, identity: AuditExportIdentity) -> Self {
        Self { pool, identity }
    }
}
impl AuditSink for PostgresAuditSink {
    fn store<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a> {
        Box::pin(async move {
            // Logical routing checks do not replace credential authentication.
            if identity != &self.identity {
                return Err(AuditSinkError::Conflict);
            }
            if record.schema_version().get() != 1 {
                return Err(AuditSinkError::UnsupportedVersion);
            }
            let created_at = unix_micros(record.created_at())?;
            let mut tx = self
                .pool
                .begin()
                .await
                .map_err(|_| AuditSinkError::Unavailable)?;
            // Acceptance waits for the application's normal durable PostgreSQL
            // commit policy. This does not configure replicas, fsync or hosting.
            sqlx::query("SET LOCAL synchronous_commit = on")
                .execute(&mut *tx)
                .await
                .map_err(|_| AuditSinkError::Unavailable)?;
            let inserted=sqlx::query("INSERT INTO application_audit_records(source_id,audit_id,schema_version,created_at_unix_us,body) VALUES($1,$2,$3,$4,$5) ON CONFLICT(source_id,audit_id) DO NOTHING")
                .bind(identity.source.as_str()).bind(record.id().get() as i64)
                .bind(i32::from(record.schema_version().get())).bind(created_at).bind(record.body())
                .execute(&mut *tx).await.map_err(|_|AuditSinkError::Unavailable)?.rows_affected();
            if inserted == 0 {
                // Compare immutable data without updating a duplicate row. A
                // conflicting restore/fork/identity reuse cannot overwrite it.
                let matches:Option<bool>=sqlx::query_scalar("SELECT schema_version=$3 AND created_at_unix_us=$4 AND body=$5 AS matches FROM application_audit_records WHERE source_id=$1 AND audit_id=$2")
                    .bind(identity.source.as_str()).bind(record.id().get() as i64)
                    .bind(i32::from(record.schema_version().get())).bind(created_at).bind(record.body())
                    .fetch_optional(&mut *tx).await.map_err(|_|AuditSinkError::Unavailable)?;
                match matches {
                    Some(true) => (),
                    Some(false) => return Err(AuditSinkError::Conflict),
                    None => return Err(AuditSinkError::Unavailable),
                }
            }
            tx.commit().await.map_err(|_| AuditSinkError::Unavailable)?;
            Ok(())
        })
    }
}
fn unix_micros(time: SystemTime) -> Result<i64, AuditSinkError> {
    let (duration, negative) = match time.duration_since(UNIX_EPOCH) {
        Ok(d) => (d, false),
        Err(e) => (e.duration(), true),
    };
    if !duration.subsec_nanos().is_multiple_of(1000) {
        return Err(AuditSinkError::Conflict);
    }
    let value = i64::try_from(duration.as_micros()).map_err(|_| AuditSinkError::Conflict)?;
    Ok(if negative { -value } else { value })
}
