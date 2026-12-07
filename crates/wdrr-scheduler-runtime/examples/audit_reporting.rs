//! Application-owned source/sink composition. See examples/audit-reporting/README.md.
#[path = "support/audit_sink.rs"]
mod audit_sink;
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{env, process::ExitCode, time::Duration};
use tokio::{sync::watch, time};
use wdrr_scheduler_core::{
    ActorId, AuditBackfillLimit, AuditDestinationId, AuditExportError, AuditExportIdentity,
    AuditExportLease, AuditRecordLimit, AuditReportingCommand, AuditReportingOutcome,
    AuditReportingRepository, AuditSinkError, AuditSourceId, ErrorCode,
};
use wdrr_scheduler_postgres::{PostgresAuditReportingRepository, migrate_postgres};
use wdrr_scheduler_runtime::{
    AuditDeliveryOutcome, AuditReporter, AuditReportingError, AuditReportingSettings,
};

type Result<T = ()> = std::result::Result<T, &'static str>;
fn reporting_error(error: AuditReportingError) -> &'static str {
    match error {
        AuditReportingError::Source(AuditExportError::Unavailable) => {
            "reporting source unavailable; replay remains possible"
        }
        AuditReportingError::Source(AuditExportError::InconsistentState) => {
            "reporting source state is inconsistent"
        }
        AuditReportingError::Source(AuditExportError::NotConfigured) => {
            "reporting source is not configured"
        }
        AuditReportingError::Source(AuditExportError::IdentityMismatch) => {
            "reporting identity does not match source binding"
        }
        AuditReportingError::Source(AuditExportError::RecordTooLarge { .. }) => {
            "audit record exceeds the configured byte limit"
        }
        AuditReportingError::Sink(AuditSinkError::Unavailable) => {
            "reporting sink unavailable; replay remains possible"
        }
        AuditReportingError::Sink(AuditSinkError::Conflict) => {
            "reporting sink refused conflicting immutable data"
        }
        AuditReportingError::Sink(AuditSinkError::UnsupportedVersion) => {
            "reporting sink refused unsupported record version"
        }
        AuditReportingError::TimedOut => "reporting step timed out; replay remains possible",
        AuditReportingError::InvalidOperationTimeout | AuditReportingError::InvalidPollDelay => {
            "invalid reporting settings"
        }
    }
}
struct DatabaseSettings {
    connections: u32,
    timeout: Duration,
    statement_ms: u64,
}
impl DatabaseSettings {
    fn load() -> Result<Self> {
        let connections = number("WDRR_REPORTING_POOL_CONNECTIONS")?;
        let timeout = duration("WDRR_REPORTING_CONNECT_TIMEOUT_MS")?;
        let statement_ms = number("WDRR_REPORTING_DB_TIMEOUT_MS")?;
        if connections == 0 || statement_ms == 0 || statement_ms > i32::MAX as u64 {
            return Err(
                "database limits must be positive and statement timeout must fit PostgreSQL milliseconds",
            );
        }
        Ok(Self {
            connections,
            timeout,
            statement_ms,
        })
    }
    async fn connect(&self, url_key: &str) -> Result<PgPool> {
        let url = required(url_key)?;
        let statement = format!("{}ms", self.statement_ms);
        time::timeout(
            self.timeout,
            PgPoolOptions::new()
                .max_connections(self.connections)
                .acquire_timeout(self.timeout)
                .after_connect(move |connection, _| {
                    let statement = statement.clone();
                    Box::pin(async move {
                        sqlx::query("SELECT set_config('statement_timeout',$1,false)")
                            .bind(statement)
                            .execute(connection)
                            .await?;
                        Ok(())
                    })
                })
                .connect(&url),
        )
        .await
        .map_err(|_| "database connection timed out")?
        .map_err(|_| "database connection unavailable")
    }
    async fn close(&self, pool: &PgPool) -> Result {
        time::timeout(self.timeout, pool.close())
            .await
            .map_err(|_| "database pool shutdown timed out")
    }
}
fn required(name: &str) -> Result<String> {
    env::var(name)
        .ok()
        .filter(|s| !s.is_empty())
        .ok_or("missing or invalid required configuration")
}
fn number<T: std::str::FromStr>(name: &str) -> Result<T> {
    required(name)?
        .parse()
        .map_err(|_| "invalid numeric configuration")
}
fn duration(name: &str) -> Result<Duration> {
    let ms: u64 = number(name)?;
    if ms == 0 {
        return Err("durations must be positive");
    }
    Ok(Duration::from_millis(ms))
}
fn identity() -> Result<AuditExportIdentity> {
    Ok(AuditExportIdentity {
        source: AuditSourceId::new(required("WDRR_AUDIT_SOURCE_ID")?)
            .map_err(|_| "invalid source identity")?,
        destination: AuditDestinationId::new(required("WDRR_AUDIT_DESTINATION_ID")?)
            .map_err(|_| "invalid destination identity")?,
    })
}
fn reporting_settings() -> Result<AuditReportingSettings> {
    AuditReportingSettings::new(
        AuditBackfillLimit::new(number("WDRR_REPORTING_BACKFILL_LIMIT")?)
            .map_err(|_| "invalid backfill limit")?,
        AuditRecordLimit::new(number("WDRR_REPORTING_RECORD_BYTES")?)
            .map_err(|_| "invalid record byte limit")?,
        AuditExportLease::new(duration("WDRR_REPORTING_LEASE_MS")?)
            .map_err(|_| "invalid reporting lease")?,
        duration("WDRR_REPORTING_OPERATION_TIMEOUT_MS")?,
        duration("WDRR_REPORTING_BUSY_MS")?,
        duration("WDRR_REPORTING_IDLE_MS")?,
        duration("WDRR_REPORTING_RETRY_MS")?,
    )
    .map_err(|_| "invalid reporting timing settings")
}
async fn shutdown_signal() -> Result {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .map_err(|_| "cannot install shutdown signal")?;
        tokio::select! {result=tokio::signal::ctrl_c()=>result.map_err(|_|"shutdown signal failed"),_=terminate.recv()=>Ok(())}
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|_| "shutdown signal failed")
    }
}
async fn execute(mode: &str) -> Result {
    let databases = DatabaseSettings::load()?;
    if mode == "migrate-source" {
        let pool = databases.connect("WDRR_SOURCE_DATABASE_URL").await?;
        let result = time::timeout(
            Duration::from_millis(databases.statement_ms),
            migrate_postgres(&pool),
        )
        .await
        .map_err(|_| "source migration timed out; inspect migration history before retry")
        .and_then(|r| r.map_err(|_| "source migration failed"));
        let closed = databases.close(&pool).await;
        result?;
        closed?;
        println!("scheduler source migrated");
        return Ok(());
    }
    if mode == "init-sink" {
        let pool = databases.connect("WDRR_REPORTING_DATABASE_URL").await?;
        let result = time::timeout(
            Duration::from_millis(databases.statement_ms),
            audit_sink::initialize(&pool),
        )
        .await
        .map_err(|_| "sink initialization timed out")
        .and_then(|r| r.map_err(|_| "sink initialization failed"));
        let closed = databases.close(&pool).await;
        result?;
        closed?;
        println!("reporting sink initialized");
        return Ok(());
    }
    let identity = identity()?;
    if mode == "configure" {
        let command = AuditReportingCommand {
            identity,
            actor: ActorId::new(required("WDRR_REPORTING_ACTOR")?)
                .map_err(|_| "invalid audit actor")?,
            reason: ErrorCode::new(required("WDRR_REPORTING_REASON")?)
                .map_err(|_| "invalid audit reason")?,
        };
        let pool = databases.connect("WDRR_SOURCE_DATABASE_URL").await?;
        let repo = PostgresAuditReportingRepository::new(pool.clone());
        let result = time::timeout(
            Duration::from_millis(databases.statement_ms),
            repo.configure(&command),
        )
        .await
        .map_err(|_| "source configuration timed out; inspect binding before retry")
        .and_then(|r| r.map_err(|_| "source configuration failed"));
        let closed = databases.close(&pool).await;
        closed?;
        match result? {
            AuditReportingOutcome::Configured | AuditReportingOutcome::AlreadyConfigured => {
                println!("reporting source configured")
            }
            AuditReportingOutcome::IdentityConflict => {
                return Err("source binding conflicts; retargeting is refused");
            }
        };
        return Ok(());
    }
    let settings = reporting_settings()?;
    // This catches identical configuration only. Aliases can identify the same
    // database; deployment provisioning must establish actual store isolation.
    if required("WDRR_SOURCE_DATABASE_URL")? == required("WDRR_REPORTING_DATABASE_URL")? {
        return Err("source and reporting stores must be separate");
    }
    let source = databases.connect("WDRR_SOURCE_DATABASE_URL").await?;
    let reporting = match databases.connect("WDRR_REPORTING_DATABASE_URL").await {
        Ok(p) => p,
        Err(e) => {
            let _ = databases.close(&source).await;
            return Err(e);
        }
    };
    let reporter = AuditReporter::new(
        PostgresAuditReportingRepository::new(source.clone()),
        identity.clone(),
        settings,
    );
    let sink = audit_sink::PostgresAuditSink::new(reporting.clone(), identity);
    let result = async {
        if mode == "once" {
            let step = reporter.step(&sink).await.map_err(reporting_error)?;
            match step.delivery {
                AuditDeliveryOutcome::Delivered { .. } => println!("reporting step delivered"),
                AuditDeliveryOutcome::Idle => {
                    println!("no current reporting claim; this is not a drain proof")
                }
                AuditDeliveryOutcome::LeaseLost { .. } => {
                    return Err("sink accepted but source lease was lost; replay remains possible");
                }
            }
            return Ok(());
        }
        let (sender, mut stop) = watch::channel(false);
        let running = reporter.run(&sink, &mut stop);
        tokio::pin!(running);
        tokio::select! {
            result=&mut running=>result.map_err(reporting_error),
            signal=shutdown_signal()=>{
                let _=sender.send(true);
                let drained=running.await.map_err(reporting_error);
                signal?;drained
            }
        }
    }
    .await;
    let source_closed = databases.close(&source).await;
    let reporting_closed = databases.close(&reporting).await;
    result.and(source_closed).and(reporting_closed)
}
#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.len() == 1 && args[0] == "--help" {
        println!(
            "usage: audit_reporting <migrate-source|init-sink|configure|once|run>\nSee examples/audit-reporting/README.md for required configuration and permissions."
        );
        return ExitCode::SUCCESS;
    }
    if args.len() != 1
        || !["migrate-source", "init-sink", "configure", "once", "run"].contains(&args[0].as_str())
    {
        eprintln!("usage: audit_reporting <migrate-source|init-sink|configure|once|run>");
        return ExitCode::FAILURE;
    }
    match execute(&args[0]).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}
