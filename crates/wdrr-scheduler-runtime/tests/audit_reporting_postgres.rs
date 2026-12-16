#[path = "../examples/support/audit_sink.rs"]
mod audit_sink;
#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
use audit_sink::PostgresAuditSink;
use postgres::PostgresFixture;
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{
    future::{Future, pending},
    num::NonZeroU16,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};
use tokio::sync::{Notify, watch};
use wdrr_scheduler_core::{
    ActorId, AuditBackfillLimit, AuditDestinationId, AuditExportIdentity, AuditExportLease,
    AuditExportRepository, AuditId, AuditRecord, AuditRecordLimit, AuditReportingCommand,
    AuditReportingRepository, AuditSink, AuditSinkError, AuditSinkFuture, AuditSourceId, ErrorCode,
};
use wdrr_scheduler_postgres::{PostgresAuditReportingRepository, migrate_postgres};
use wdrr_scheduler_runtime::{
    AuditDeliveryOutcome, AuditReporter, AuditReportingError, AuditReportingSettings,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::test]
#[ignore = "requires Docker or CREATEROLE on a separate disposable reporting database"]
async fn sink_needs_only_insert_and_select_and_never_grants_record_mutation() -> Result {
    let pair = Pair::start().await?;
    let role = format!("synthetic_report_writer_{}", std::process::id());
    sqlx::raw_sql(&format!("CREATE ROLE {role} LOGIN PASSWORD 'synthetic-fixture-only'; GRANT USAGE ON SCHEMA public TO {role}; GRANT INSERT,SELECT ON application_audit_records TO {role}"))
        .execute(&pair.reporting).await?;
    let options = pair
        .reporting
        .connect_options()
        .as_ref()
        .clone()
        .username(&role)
        .password("synthetic-fixture-only");
    let writer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let sink = PostgresAuditSink::new(writer.clone(), identity());
    let record = AuditRecord::new(
        AuditId::new(7)?,
        std::time::SystemTime::UNIX_EPOCH - Duration::from_micros(1),
        NonZeroU16::new(1).unwrap(),
        b"{}".to_vec(),
        AuditRecordLimit::new(2)?,
    )?;
    sink.store(&identity(), &record).await?;
    sink.store(&identity(), &record).await?;
    let (update,delete):(bool,bool)=sqlx::query_as("SELECT has_table_privilege(current_user,'application_audit_records','UPDATE'),has_table_privilege(current_user,'application_audit_records','DELETE')").fetch_one(&writer).await?;
    assert!(!update && !delete);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT created_at_unix_us FROM application_audit_records WHERE audit_id=7"
        )
        .fetch_one(&writer)
        .await?,
        -1
    );
    writer.close().await;
    sqlx::raw_sql(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
        .execute(&pair.reporting)
        .await?;
    Ok(())
}
struct Pair {
    source: PostgresFixture,
    reporting: PgPool,
    _container: Option<ContainerAsync<Postgres>>,
}
impl Pair {
    async fn start() -> Result<Self> {
        let source = PostgresFixture::start().await?;
        let (url, container) = match std::env::var("WDRR_TEST_REPORTING_DATABASE_URL") {
            Ok(url) => (url, None),
            Err(std::env::VarError::NotPresent) => {
                let c = Postgres::default().with_tag("17-alpine").start().await?;
                (
                    format!(
                        "postgres://postgres:postgres@{}:{}/postgres",
                        c.get_host().await?,
                        c.get_host_port_ipv4(5432).await?
                    ),
                    Some(c),
                )
            }
            Err(error) => return Err(error.into()),
        };
        let reporting = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await?;
        audit_sink::initialize(&reporting).await?;
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT to_regclass('application_audit_records') IS NULL"
            )
            .fetch_one(&source.pool)
            .await?,
            "reporting must use a separate disposable database"
        );
        Ok(Self {
            source,
            reporting,
            _container: container,
        })
    }
    async fn configure(&self) -> Result<PostgresAuditReportingRepository> {
        migrate_postgres(&self.source.pool).await?;
        let repo = PostgresAuditReportingRepository::new(self.source.pool.clone());
        repo.configure(&command()).await?;
        Ok(repo)
    }
    fn sink(&self) -> PostgresAuditSink {
        PostgresAuditSink::new(self.reporting.clone(), identity())
    }
}
fn identity() -> AuditExportIdentity {
    AuditExportIdentity {
        source: AuditSourceId::new("synthetic-source").unwrap(),
        destination: AuditDestinationId::new("synthetic-reporting").unwrap(),
    }
}
fn command() -> AuditReportingCommand {
    AuditReportingCommand {
        identity: identity(),
        actor: ActorId::new("synthetic-operator").unwrap(),
        reason: ErrorCode::new("reporting-enable").unwrap(),
    }
}
fn settings() -> AuditReportingSettings {
    AuditReportingSettings::new(
        AuditBackfillLimit::new(1).unwrap(),
        AuditRecordLimit::new(65536).unwrap(),
        AuditExportLease::new(Duration::from_secs(30)).unwrap(),
        Duration::from_secs(2),
        Duration::from_millis(10),
        Duration::from_millis(20),
        Duration::from_millis(30),
    )
    .unwrap()
}
async fn expire(pair: &Pair, id: AuditId) -> Result {
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE audit_id=$1").bind(id.get() as i64).execute(&pair.source.pool).await?;
    Ok(())
}
async fn receipt(pair: &Pair, id: AuditId) -> Result<(i64, bool)> {
    Ok(sqlx::query_as("SELECT generation,published_at IS NOT NULL FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1").bind(id.get() as i64).fetch_one(&pair.source.pool).await?)
}
async fn sink_count(pair: &Pair) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM application_audit_records")
            .fetch_one(&pair.reporting)
            .await?,
    )
}
async fn source_snapshot(pair: &Pair) -> Result<String> {
    Ok(sqlx::query_scalar("SELECT jsonb_build_object('audit',(SELECT jsonb_agg(a ORDER BY audit_id) FROM scheduler_audit a),'jobs',(SELECT jsonb_agg(j ORDER BY job_id) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(q ORDER BY ring_position) FROM scheduler_user_queues q),'partitions',(SELECT jsonb_agg(p ORDER BY provider) FROM scheduler_partitions p),'rates',(SELECT jsonb_agg(r ORDER BY effective_user) FROM scheduler_user_rates r),'capacity',(SELECT jsonb_agg(c) FROM scheduler_capacity c),'outbox',(SELECT jsonb_agg(o ORDER BY delivery_id) FROM scheduler_outbox o))::text").fetch_one(&pair.source.pool).await?)
}
struct ObservedSink {
    sink: PostgresAuditSink,
    source: PgPool,
    records: Mutex<Vec<AuditRecord>>,
}
impl AuditSink for ObservedSink {
    fn store<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a> {
        Box::pin(async move {
            let mut tx = self
                .source
                .begin()
                .await
                .map_err(|_| AuditSinkError::Unavailable)?;
            sqlx::query("SELECT singleton FROM scheduler_audit_reporting_state FOR UPDATE NOWAIT")
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| AuditSinkError::Unavailable)?;
            sqlx::query("SELECT audit_id FROM scheduler_audit_reporting_deliveries WHERE audit_id=$1 FOR UPDATE NOWAIT").bind(record.id().get() as i64).fetch_one(&mut *tx).await.map_err(|_|AuditSinkError::Unavailable)?;
            tx.rollback()
                .await
                .map_err(|_| AuditSinkError::Unavailable)?;
            self.sink.store(key, record).await?;
            self.records.lock().unwrap().push(record.clone());
            Ok(())
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or separate WDRR_TEST_DATABASE_URL and WDRR_TEST_REPORTING_DATABASE_URL"]
async fn separate_store_delivers_outside_source_locks_and_compares_duplicates_without_updates()
-> Result {
    let pair = Pair::start().await?;
    let repo = pair.configure().await?;
    sqlx::raw_sql("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) VALUES('sample','tenant','provider',1,'provider',1,1,1,1,1,64,2,2,1,1,1); INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,next_sequence,head_sequence,weight,pending_count) VALUES('sample','tenant','provider','user',2,1,1,1); INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at) VALUES('job','sample','tenant','provider','user',1,'request',1,'inline',1,convert_to('synthetic-private-payload','UTF8'),clock_timestamp()+interval '1 hour'); INSERT INTO scheduler_audit(scope,namespace,tenant,provider,effective_user,job_id,actor,action,reason) VALUES('partition','sample','tenant','provider','user','job','operator','synthetic-event','synthetic-reason')").execute(&pair.source.pool).await?;
    let before = source_snapshot(&pair).await?;
    let sink = ObservedSink {
        sink: pair.sink(),
        source: pair.source.pool.clone(),
        records: Mutex::new(vec![]),
    };
    let reporter = AuditReporter::new(repo, identity(), settings());
    for _ in 0..2 {
        assert!(matches!(
            reporter.step(&sink).await?.delivery,
            AuditDeliveryOutcome::Delivered { .. }
        ));
    }
    assert_eq!(
        reporter.step(&sink).await?.delivery,
        AuditDeliveryOutcome::Idle
    );
    assert_eq!(sink_count(&pair).await?, 2);
    assert_eq!(source_snapshot(&pair).await?, before);
    let records = sink.records.lock().unwrap().clone();
    assert_eq!(records.len(), 2);
    for record in &records {
        let stored: Vec<u8> = sqlx::query_scalar(
            "SELECT body FROM application_audit_records WHERE source_id=$1 AND audit_id=$2",
        )
        .bind(identity().source.as_str())
        .bind(record.id().get() as i64)
        .fetch_one(&pair.reporting)
        .await?;
        assert_eq!(stored, record.body());
        assert!(!String::from_utf8(stored)?.contains("synthetic-private-payload"));
        assert_eq!(receipt(&pair, record.id()).await?, (1, true));
    }
    let record = &records[0];
    let key = identity();
    let xmin: String =
        sqlx::query_scalar("SELECT xmin::text FROM application_audit_records WHERE audit_id=$1")
            .bind(record.id().get() as i64)
            .fetch_one(&pair.reporting)
            .await?;
    let (one, two) = tokio::join!(sink.sink.store(&key, record), sink.sink.store(&key, record));
    one?;
    two?;
    audit_sink::initialize(&pair.reporting).await?;
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM application_audit_records WHERE audit_id=$1"
        )
        .bind(record.id().get() as i64)
        .fetch_one(&pair.reporting)
        .await?,
        xmin
    );
    assert_eq!(sink_count(&pair).await?, 2);
    for altered in [
        AuditRecord::new(
            record.id(),
            record.created_at(),
            NonZeroU16::new(1).unwrap(),
            b"{\"synthetic\":\"different\"}".to_vec(),
            AuditRecordLimit::new(1024)?,
        )?,
        AuditRecord::new(
            record.id(),
            record.created_at() + Duration::from_micros(1),
            NonZeroU16::new(1).unwrap(),
            record.body().to_vec(),
            AuditRecordLimit::new(65536)?,
        )?,
    ] {
        assert_eq!(
            sink.sink.store(&key, &altered).await,
            Err(AuditSinkError::Conflict)
        );
    }
    let version = AuditRecord::new(
        record.id(),
        record.created_at(),
        NonZeroU16::new(2).unwrap(),
        record.body().to_vec(),
        AuditRecordLimit::new(65536)?,
    )?;
    assert_eq!(
        sink.sink.store(&key, &version).await,
        Err(AuditSinkError::UnsupportedVersion)
    );
    for wrong in [
        AuditExportIdentity {
            source: AuditSourceId::new("other")?,
            ..key.clone()
        },
        AuditExportIdentity {
            destination: AuditDestinationId::new("other")?,
            ..key.clone()
        },
    ] {
        assert_eq!(
            sink.sink.store(&wrong, record).await,
            Err(AuditSinkError::Conflict)
        );
    }
    Ok(())
}

#[derive(Debug)]
struct BeforeReporting;
impl sqlx::migrate::MigrationSource<'static> for BeforeReporting {
    fn resolve(
        self,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = std::result::Result<
                        Vec<sqlx::migrate::Migration>,
                        Box<dyn std::error::Error + Send + Sync>,
                    >,
                > + Send
                + 'static,
        >,
    > {
        Box::pin(async {
            Ok(sqlx::migrate!("../wdrr-scheduler-postgres/migrations")
                .iter()
                .filter(|m| m.version < 20261207163821)
                .cloned()
                .collect())
        })
    }
}
struct AfterCommit {
    sink: PostgresAuditSink,
    hang: bool,
    entered: Notify,
    record: Mutex<Option<AuditRecord>>,
}
impl AuditSink for AfterCommit {
    fn store<'a>(
        &'a self,
        key: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a> {
        Box::pin(async move {
            self.sink.store(key, record).await?;
            *self.record.lock().unwrap() = Some(record.clone());
            self.entered.notify_one();
            if self.hang {
                pending::<()>().await;
            }
            Err(AuditSinkError::Unavailable)
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or separate WDRR_TEST_DATABASE_URL and WDRR_TEST_REPORTING_DATABASE_URL"]
async fn lost_sink_response_preserves_bounded_backfill_and_replays_immutable_durable_acceptance()
-> Result {
    let pair = Pair::start().await?;
    sqlx::migrate::Migrator::new(BeforeReporting)
        .await?
        .run(&pair.source.pool)
        .await?;
    let ids:Vec<i64>=sqlx::query_scalar("INSERT INTO scheduler_audit(scope,actor,action) SELECT 'global','operator','synthetic-history' FROM generate_series(1,3) RETURNING audit_id").fetch_all(&pair.source.pool).await?;
    let repo = pair.configure().await?;
    let before = source_snapshot(&pair).await?;
    let sink = AfterCommit {
        sink: pair.sink(),
        hang: false,
        entered: Notify::new(),
        record: Mutex::new(None),
    };
    let reporter = AuditReporter::new(repo, identity(), settings());
    assert_eq!(
        reporter.step(&sink).await,
        Err(AuditReportingError::Sink(AuditSinkError::Unavailable))
    );
    let record = sink.record.lock().unwrap().clone().unwrap();
    // Configuration was captured before the first backfill pass, so its
    // delivery is eligible first even though its audit ID is higher.
    let configuration: i64 =
        sqlx::query_scalar("SELECT audit_id FROM scheduler_audit WHERE actor=$1")
            .bind(command().actor.as_str())
            .fetch_one(&pair.source.pool)
            .await?;
    assert_eq!(record.id().get(), configuration as u64);
    assert_eq!(sink_count(&pair).await?, 1);
    assert_eq!(receipt(&pair, record.id()).await?, (1, false));
    let progress: (i64, bool) = sqlx::query_as(
        "SELECT backfill_after_audit_id,backfill_complete FROM scheduler_audit_reporting_state",
    )
    .fetch_one(&pair.source.pool)
    .await?;
    assert_eq!(progress, (ids[0], false));
    // The first backfilled record was waiting before the failed claim
    // expired. It must get a turn before replay, even after a long pause.
    sqlx::query("UPDATE scheduler_audit_reporting_deliveries SET lease_expires_at=clock_timestamp() WHERE audit_id=$1")
        .bind(configuration).execute(&pair.source.pool).await?;
    let waiting = reporter.step(&sink.sink).await?;
    assert_eq!(waiting.backfill.examined, 1);
    assert_eq!(
        waiting.delivery,
        AuditDeliveryOutcome::Delivered {
            audit_id: AuditId::new(ids[0] as u64)?
        }
    );
    assert_eq!(receipt(&pair, record.id()).await?, (1, false));
    let step = reporter.step(&sink.sink).await?;
    assert_eq!(step.backfill.examined, 1);
    assert_eq!(
        step.delivery,
        AuditDeliveryOutcome::Delivered {
            audit_id: record.id()
        }
    );
    assert_eq!(receipt(&pair, record.id()).await?, (2, true));
    for _ in 0..4 {
        if reporter.step(&sink.sink).await?.delivery == AuditDeliveryOutcome::Idle {
            break;
        }
    }
    assert_eq!(sink_count(&pair).await?, 4);
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM scheduler_audit_reporting_deliveries WHERE published_at IS NOT NULL").fetch_one(&pair.source.pool).await?,4);
    assert_eq!(source_snapshot(&pair).await?, before);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or separate WDRR_TEST_DATABASE_URL and WDRR_TEST_REPORTING_DATABASE_URL"]
async fn shutdown_timeout_or_dropped_step_after_sink_commit_remains_replayable() -> Result {
    for abort in [false, true] {
        let pair = Pair::start().await?;
        let repo = pair.configure().await?;
        let sink = Arc::new(AfterCommit {
            sink: pair.sink(),
            hang: true,
            entered: Notify::new(),
            record: Mutex::new(None),
        });
        let (sender, mut stop) = watch::channel(false);
        let running_sink = sink.clone();
        let task = tokio::spawn(async move {
            AuditReporter::new(repo, identity(), settings())
                .run(running_sink.as_ref(), &mut stop)
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), sink.entered.notified()).await?;
        if abort {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            sender.send(true)?;
            assert!(!task.is_finished());
            tokio::time::timeout(Duration::from_secs(3), task).await???;
        }
        let record = sink.record.lock().unwrap().clone().unwrap();
        assert_eq!(sink_count(&pair).await?, 1);
        assert_eq!(receipt(&pair, record.id()).await?, (1, false));
        expire(&pair, record.id()).await?;
        let reporter = AuditReporter::new(
            PostgresAuditReportingRepository::new(pair.source.pool.clone()),
            identity(),
            settings(),
        );
        assert_eq!(
            reporter.step(&sink.sink).await?.delivery,
            AuditDeliveryOutcome::Delivered {
                audit_id: record.id()
            }
        );
        assert_eq!(receipt(&pair, record.id()).await?, (2, true));
        assert_eq!(sink_count(&pair).await?, 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or separate WDRR_TEST_DATABASE_URL and WDRR_TEST_REPORTING_DATABASE_URL"]
async fn failed_source_ack_replays_sink_acceptance_and_conflicting_store_never_acknowledges()
-> Result {
    let pair = Pair::start().await?;
    let repo = pair.configure().await?;
    sqlx::raw_sql("CREATE SEQUENCE ack_fault_calls; CREATE FUNCTION ack_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('ack_fault_calls')=1 THEN RAISE EXCEPTION 'synthetic ack failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER ack_fault BEFORE UPDATE ON scheduler_audit_reporting_deliveries FOR EACH ROW WHEN (NEW.published_at IS NOT NULL) EXECUTE FUNCTION ack_fault()").execute(&pair.source.pool).await?;
    let sink = ObservedSink {
        sink: pair.sink(),
        source: pair.source.pool.clone(),
        records: Mutex::new(vec![]),
    };
    let reporter = AuditReporter::new(repo.clone(), identity(), settings());
    assert_eq!(
        reporter.step(&sink).await,
        Err(AuditReportingError::Source(
            wdrr_scheduler_core::AuditExportError::Unavailable
        ))
    );
    let record = sink.records.lock().unwrap()[0].clone();
    assert_eq!(receipt(&pair, record.id()).await?, (1, false));
    assert_eq!(sink_count(&pair).await?, 1);
    expire(&pair, record.id()).await?;
    assert_eq!(
        reporter.step(&sink).await?.delivery,
        AuditDeliveryOutcome::Delivered {
            audit_id: record.id()
        }
    );
    assert_eq!(receipt(&pair, record.id()).await?, (2, true));
    assert_eq!(sink_count(&pair).await?, 1);
    sqlx::query("INSERT INTO scheduler_audit(scope,actor,action) VALUES('global','operator','synthetic-conflict')").execute(&pair.source.pool).await?;
    let original = repo
        .claim(
            &identity(),
            AuditExportLease::new(Duration::from_secs(30))?,
            AuditRecordLimit::new(65536)?,
        )
        .await?
        .unwrap();
    let conflict = AuditRecord::new(
        original.record.id(),
        original.record.created_at(),
        NonZeroU16::new(1).unwrap(),
        b"{\"synthetic\":\"conflict\"}".to_vec(),
        AuditRecordLimit::new(1024)?,
    )?;
    sink.sink.store(&identity(), &conflict).await?;
    expire(&pair, original.record.id()).await?;
    let (_sender, mut stop) = watch::channel(false);
    assert_eq!(
        reporter.run(&sink.sink, &mut stop).await,
        Err(AuditReportingError::Sink(AuditSinkError::Conflict))
    );
    assert_eq!(receipt(&pair, original.record.id()).await?, (2, false));
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT body FROM application_audit_records WHERE audit_id=$1")
            .bind(original.record.id().get() as i64)
            .fetch_one(&pair.reporting)
            .await?;
    assert_eq!(stored, conflict.body());
    Ok(())
}
