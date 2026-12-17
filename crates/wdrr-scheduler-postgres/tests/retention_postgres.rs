mod support {
    pub mod postgres;
    pub mod transaction_retry;
}
use sqlx::{PgPool, Row};
use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;
type TestResult = Result<(), Box<dyn std::error::Error>>;

async fn seed(pool: &PgPool) -> TestResult {
    sqlx::query("INSERT INTO scheduler_capacity(max_pending) VALUES (1000)")
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions(namespace,tenant,provider,default_weight,user_rate_scope,\
        user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,\
        max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted) \
        VALUES ('sample','tenant','provider',1,'provider',1,1,1,1,1,1000,1000,1000,1,4,2)")
        .execute(pool).await?;
    Ok(())
}
fn job(id: &str) -> NewJob {
    NewJob {
        id: JobId::new(id).unwrap(),
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new(id).unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request").unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1, 2, 3],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}
fn cancel_command(id: &str) -> CancellationCommand {
    CancellationCommand {
        job_id: JobId::new(id).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("requested").unwrap(),
    }
}
fn event() -> CancellationEvent {
    CancellationEvent {
        event_type: EventType::new("job.cancelled").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![4, 5],
    }
}
async fn terminal(pool: &PgPool, job: &NewJob) -> TestResult {
    PostgresAdmissionRepository::new(pool.clone())
        .admit(job)
        .await?;
    PostgresCancellationRepository::new(pool.clone())
        .cancel(
            &cancel_command(job.id.as_str()),
            &event(),
            OutboxLimits::new(10)?,
        )
        .await?;
    Ok(())
}
fn command(class: RetentionClass, limit: u16) -> RetentionCommand {
    RetentionCommand {
        class,
        window: RetentionWindow::new(Duration::from_micros(1)).unwrap(),
        limit: RetentionLimit::new(limit).unwrap(),
        after: None,
        actor: ActorId::new("maintenance").unwrap(),
        reason: ErrorCode::new("retention-policy").unwrap(),
    }
}
async fn publish(pool: &PgPool) -> TestResult {
    sqlx::query(
        "UPDATE scheduler_outbox SET published_at=clock_timestamp() WHERE published_at IS NULL",
    )
    .execute(pool)
    .await?;
    Ok(())
}
async fn retained_state(pool: &PgPool) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object(\
        'capacity',(SELECT jsonb_agg(to_jsonb(t) ORDER BY singleton) FROM scheduler_capacity t),\
        'partitions',(SELECT jsonb_agg(to_jsonb(t) ORDER BY namespace,tenant,provider) FROM scheduler_partitions t),\
        'queues',(SELECT jsonb_agg(to_jsonb(t) ORDER BY effective_user) FROM scheduler_user_queues t),\
        'rates',(SELECT jsonb_agg(to_jsonb(t) ORDER BY effective_user) FROM scheduler_user_rates t),\
        'jobs',(SELECT jsonb_agg(to_jsonb(t)-'payload_bytes'-'payload_reference'-'payload_digest'-'payload_scrubbed_at' ORDER BY job_id) FROM scheduler_jobs t),\
        'outbox',(SELECT jsonb_agg(to_jsonb(t)-'body'-'body_scrubbed_at' ORDER BY delivery_id) FROM scheduler_outbox t))::text")
        .fetch_one(pool).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn scrubs_inline_and_reference_content_preserving_admission_and_lifecycle_history()
-> TestResult {
    scrub_after_fresh_migration("off").await
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn quoted_fresh_schema_allows_inline_and_reference_scrubbing() -> TestResult {
    scrub_after_fresh_migration("on").await
}

async fn scrub_after_fresh_migration(quoting: &str) -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let options = (*fixture.pool.connect_options())
        .clone()
        .options([("quote_all_identifiers", quoting)]);
    let pool = &PgPool::connect_with(options).await?;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    let first = job("inline");
    let mut second = job("reference");
    second.payload = JobPayload::Reference {
        version: NonZeroU16::new(2).unwrap(),
        key: PayloadReferenceId::new("object/é").unwrap(),
    };
    terminal(pool, &first).await?;
    terminal(pool, &second).await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let blocked = repository
        .scrub(&command(RetentionClass::TerminalJobPayload, 100))
        .await?;
    assert_eq!(
        (blocked.examined, blocked.scrubbed, blocked.skipped),
        (2, 0, 2)
    );
    publish(pool).await?;
    let before = retained_state(pool).await?;
    let mut recent = command(RetentionClass::TerminalJobPayload, 100);
    recent.window = RetentionWindow::new(Duration::from_secs(3600))?;
    assert_eq!(repository.scrub(&recent).await?.examined, 0);
    let batch = repository
        .scrub(&command(RetentionClass::TerminalJobPayload, 100))
        .await?;
    assert_eq!(
        (
            batch.examined,
            batch.scrubbed,
            batch.skipped,
            batch.removed_bytes
        ),
        (2, 2, 0, 12)
    );
    let bodies = repository
        .scrub(&command(RetentionClass::PublishedOutboxBody, 100))
        .await?;
    assert_eq!((bodies.scrubbed, bodies.removed_bytes), (2, 4));
    assert_eq!(retained_state(pool).await?, before);
    let admission = PostgresAdmissionRepository::new(pool.clone());
    for original in [&first, &second] {
        assert_eq!(
            admission.admit(original).await?,
            AdmissionOutcome::AlreadyPresent
        );
        let mut conflict = original.clone();
        conflict.payload = match &original.payload {
            JobPayload::Inline { version, .. } => JobPayload::Inline {
                version: *version,
                bytes: vec![9],
            },
            JobPayload::Reference { version, .. } => JobPayload::Reference {
                version: *version,
                key: PayloadReferenceId::new("different").unwrap(),
            },
        };
        assert_eq!(
            admission.admit(&conflict).await,
            Err(AdmissionError::ConflictingJobId)
        );
        let mut conflict = original.clone();
        conflict.application_reference = ApplicationReferenceId::new("different").unwrap();
        assert_eq!(
            admission.admit(&conflict).await,
            Err(AdmissionError::ConflictingJobId)
        );
        assert!(matches!(
            PostgresCancellationRepository::new(pool.clone())
                .cancel(
                    &cancel_command(original.id.as_str()),
                    &event(),
                    OutboxLimits::new(10)?
                )
                .await?,
            CancellationOutcome::AlreadyCancelled { .. }
        ));
    }
    let audits:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action IN ('job-payload-scrubbed','outbox-body-scrubbed') AND actor='maintenance' AND reason='retention-policy' AND retention_window_us=1").fetch_one(pool).await?;
    assert_eq!(audits, 4);
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::TerminalJobPayload, 100))
            .await?
            .examined,
        0
    );
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::PublishedOutboxBody, 100))
            .await?
            .examined,
        0
    );
    assert!(
        sqlx::query("UPDATE scheduler_jobs SET state='pending' WHERE job_id='inline'")
            .execute(pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE scheduler_outbox SET published_at=NULL WHERE body_scrubbed_at IS NOT NULL"
        )
        .execute(pool)
        .await
        .is_err()
    );
    let empty:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE payload_bytes IS NULL AND payload_reference IS NULL AND octet_length(payload_digest)=32 AND payload_scrubbed_at IS NOT NULL").fetch_one(pool).await?;
    assert_eq!(empty, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn bounded_prefix_continues_past_locks_and_unpublished_then_revisits_them() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    for id in ["a", "b", "c"] {
        terminal(pool, &job(id)).await?;
    }
    sqlx::query("UPDATE scheduler_jobs SET terminal_at='2026-01-01' WHERE state='cancelled'")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE scheduler_outbox SET published_at=clock_timestamp() WHERE job_id<>'a'")
        .execute(pool)
        .await?;
    let mut lock = pool.begin().await?;
    sqlx::query("SELECT job_id FROM scheduler_jobs WHERE job_id='b' FOR UPDATE")
        .execute(&mut *lock)
        .await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let mut request = command(RetentionClass::TerminalJobPayload, 1);
    let a = repository.scrub(&request).await?;
    assert_eq!((a.examined, a.skipped), (1, 1));
    request.after = a.next;
    let b = repository.scrub(&request).await?;
    assert_eq!((b.examined, b.skipped), (1, 1));
    request.after = b.next;
    let c = repository.scrub(&request).await?;
    assert_eq!(c.scrubbed, 1);
    request.after = c.next;
    let end = repository.scrub(&request).await?;
    assert_eq!(end.examined, 0);
    assert!(end.next.is_none());
    lock.rollback().await?;
    publish(pool).await?;
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::TerminalJobPayload, 100))
            .await?
            .scrubbed,
        2
    );
    // Every audit has exactly one changed record; repeated sweeps add nothing.
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='job-payload-scrubbed'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(audits, 3);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn concurrent_passes_scrub_and_audit_once_and_audit_failure_rolls_back_pass() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    for id in ["a", "b"] {
        terminal(pool, &job(id)).await?;
    }
    publish(pool).await?;
    sqlx::raw_sql("CREATE FUNCTION reject_retention() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.action='job-payload-scrubbed' AND NEW.job_id='b' THEN RAISE EXCEPTION 'fixture audit failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_retention BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION reject_retention();").execute(pool).await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let request = command(RetentionClass::TerminalJobPayload, 100);
    assert_eq!(
        repository.scrub(&request).await,
        Err(RetentionError::Unavailable)
    );
    let scrubbed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_jobs WHERE payload_scrubbed_at IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(scrubbed, 0);
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='job-payload-scrubbed'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(audits, 0);
    sqlx::raw_sql(
        "DROP TRIGGER reject_retention ON scheduler_audit; DROP FUNCTION reject_retention();",
    )
    .execute(pool)
    .await?;
    let (a, b) = tokio::join!(repository.scrub(&request), repository.scrub(&request));
    assert_eq!(a?.scrubbed + b?.scrubbed, 2);
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='job-payload-scrubbed'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(audits, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn excludes_active_jobs_and_live_claims_and_respects_separate_windows() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    let admission = PostgresAdmissionRepository::new(pool.clone());
    for id in ["pending", "retry", "leased", "sidelined"] {
        admission.admit(&job(id)).await?;
    }
    sqlx::query("UPDATE scheduler_jobs SET state='retry_wait' WHERE job_id='retry'")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET state='sidelined' WHERE job_id='sidelined'")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE scheduler_jobs SET state='leased',lease_token='token',lease_owner='worker',claimed_at=clock_timestamp(),lease_expires_at=clock_timestamp()+interval '1 hour',handoff_expires_at=clock_timestamp()+interval '1 minute' WHERE job_id='leased'").execute(pool).await?;
    for id in ["cancelled", "expired", "failed", "succeeded"] {
        terminal(pool, &job(id)).await?;
    }
    for state in ["expired", "failed", "succeeded"] {
        sqlx::query("UPDATE scheduler_jobs SET state=$1 WHERE job_id=$1")
            .bind(state)
            .execute(pool)
            .await?;
    }
    publish(pool).await?;
    // A published historical event on active work must also remain untouched.
    sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body,published_at) VALUES ('active-event','pending',1,'job.recorded',1,$1,clock_timestamp())").bind(vec![7u8]).execute(pool).await?;
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()+interval '1 hour' WHERE job_id='failed'").execute(pool).await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let mut recent = command(RetentionClass::PublishedOutboxBody, 100);
    recent.window = RetentionWindow::new(Duration::from_secs(3600))?;
    assert_eq!(repository.scrub(&recent).await?.examined, 0);
    let before = retained_state(pool).await?;
    let jobs = repository
        .scrub(&command(RetentionClass::TerminalJobPayload, 100))
        .await?;
    assert_eq!(jobs.scrubbed, 4);
    let bodies = repository
        .scrub(&command(RetentionClass::PublishedOutboxBody, 100))
        .await?;
    assert_eq!(
        (bodies.examined, bodies.scrubbed, bodies.skipped),
        (5, 3, 2)
    );
    assert_eq!(retained_state(pool).await?, before);
    let untouched:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE job_id IN ('pending','retry','leased','sidelined') AND payload_bytes IS NOT NULL AND payload_scrubbed_at IS NULL AND terminal_at IS NULL").fetch_one(pool).await?;
    assert_eq!(untouched, 4);
    sqlx::query("UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()-interval '1 second' WHERE job_id='failed'").execute(pool).await?;
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::PublishedOutboxBody, 100))
            .await?
            .scrubbed,
        1
    );
    Ok(())
}

struct Publisher;
impl OutboxPublisher for Publisher {
    fn publish<'a>(&'a self, envelope: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            assert_eq!(envelope.body, vec![4, 5]);
            Ok(())
        })
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unpublished_delivery_survives_cleanup_then_publishes_its_original_body() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    terminal(pool, &job("a")).await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::TerminalJobPayload, 1))
            .await?
            .skipped,
        1
    );
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::PublishedOutboxBody, 1))
            .await?
            .examined,
        0
    );
    assert!(matches!(
        PostgresOutboxDispatcher::new(pool.clone())
            .dispatch_one(&Publisher, Duration::from_secs(10))
            .await?,
        OutboxDispatchOutcome::Published { .. }
    ));
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::PublishedOutboxBody, 1))
            .await?
            .scrubbed,
        1
    );
    assert_eq!(
        repository
            .scrub(&command(RetentionClass::TerminalJobPayload, 1))
            .await?
            .scrubbed,
        1
    );
    assert_eq!(
        PostgresOutboxDispatcher::new(pool.clone())
            .dispatch_one(&Publisher, Duration::from_secs(10))
            .await?,
        OutboxDispatchOutcome::Idle
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn invalid_cursor_refuses_before_storage_and_tied_timestamp_cursor_preserves_precision()
-> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    for id in ["a", "b"] {
        terminal(pool, &job(id)).await?;
    }
    publish(pool).await?;
    sqlx::query("UPDATE scheduler_outbox SET published_at='2026-01-01 00:00:00.123456+00'")
        .execute(pool)
        .await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let mut request = command(RetentionClass::PublishedOutboxBody, 1);
    request.after = Some(RetentionCursor {
        sweep_started_at: UNIX_EPOCH + Duration::from_secs(253_402_300_799),
        since: UNIX_EPOCH + Duration::from_nanos(1),
        id: RetentionRecordId::new("a")?,
    });
    assert_eq!(
        repository.scrub(&request).await,
        Err(RetentionError::InvalidCursor)
    );
    request.after = Some(RetentionCursor {
        sweep_started_at: UNIX_EPOCH + Duration::from_secs(253_402_300_799),
        since: UNIX_EPOCH - Duration::from_secs(1),
        id: RetentionRecordId::new("a")?,
    });
    let first = repository.scrub(&request).await?;
    assert_eq!(first.scrubbed, 1);
    assert_eq!(
        first
            .next
            .as_ref()
            .unwrap()
            .since
            .duration_since(UNIX_EPOCH)?
            .subsec_micros(),
        123456
    );
    request.after = first.next;
    assert_eq!(repository.scrub(&request).await?.scrubbed, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn schema_upgrade_backfills_conservatively_and_replays_without_scrubbing() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    for migration in sqlx::migrate!("./migrations").iter() {
        if migration.version < 20261201160000 {
            sqlx::raw_sql(&migration.sql).execute(pool).await?;
        }
    }
    seed(pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence) VALUES ('sample','tenant','provider','user',1,3)").execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) VALUES ('old-terminal','sample','tenant','provider','user',1,'request',1,'inline',1,$1,'succeeded',clock_timestamp()+interval '1 hour'),('old-active','sample','tenant','provider','user',2,'request',1,'inline',1,$1,'pending',clock_timestamp()+interval '1 hour')").bind(vec![1u8,2,3]).execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body,published_at) VALUES ('old-event','old-terminal',1,'job.succeeded',1,$1,clock_timestamp()-interval '1 year')").bind(vec![9u8]).execute(pool).await?;
    let before: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await?;
    let ddl = include_str!("../migrations/20261201160000_add_payload_retention.sql");
    sqlx::raw_sql(ddl).execute(pool).await?;
    let anchor: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT terminal_at FROM scheduler_jobs WHERE job_id='old-terminal'")
            .fetch_one(pool)
            .await?;
    assert!(anchor >= before);
    sqlx::raw_sql(ddl).execute(pool).await?;
    migrate_postgres(pool).await?;
    migrate_postgres(pool).await?;
    let after: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT terminal_at FROM scheduler_jobs WHERE job_id='old-terminal'")
            .fetch_one(pool)
            .await?;
    assert_eq!(anchor, after);
    let unchanged:i64=sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE payload_bytes=$1 AND payload_digest IS NULL AND payload_scrubbed_at IS NULL").bind(vec![1u8,2,3]).fetch_one(pool).await?;
    assert_eq!(unchanged, 2);
    let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit")
        .fetch_one(pool)
        .await?;
    assert_eq!(audits, 0);
    for (name, table, needle) in [
        (
            "scheduler_jobs_retained_payload_check",
            "scheduler_jobs",
            "octet_length(payload_digest) = 32",
        ),
        (
            "scheduler_jobs_terminal_time_check",
            "scheduler_jobs",
            "isfinite(terminal_at)",
        ),
        (
            "scheduler_outbox_retained_body_check",
            "scheduler_outbox",
            "published_at IS NOT NULL",
        ),
        (
            "scheduler_audit_retention_values_check",
            "scheduler_audit",
            "retention_delivery_id IS NOT NULL",
        ),
    ] {
        let definition:String=sqlx::query_scalar("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid=$1::regclass AND conname=$2").bind(table).bind(name).fetch_one(pool).await?;
        assert!(definition.contains(needle), "{definition}");
    }
    for (name, needle) in [
        ("scheduler_jobs_retention", "terminal_at, job_id"),
        ("scheduler_outbox_retention", "published_at, delivery_id"),
        ("scheduler_outbox_job_unpublished", "published_at IS NULL"),
    ] {
        let definition: String = sqlx::query_scalar(
            "SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema() AND indexname=$1",
        )
        .bind(name)
        .fetch_one(pool)
        .await?;
        assert!(definition.contains(needle), "{definition}");
    }
    // Original shape constraints remain enforced for rows that have not been scrubbed.
    for statement in [
        "UPDATE scheduler_jobs SET payload_bytes=NULL WHERE job_id='old-active'",
        "UPDATE scheduler_jobs SET payload_scrubbed_at=clock_timestamp(),payload_bytes=NULL,payload_digest=sha256('abc'::bytea) WHERE job_id='old-active'",
        "UPDATE scheduler_jobs SET terminal_at='infinity' WHERE job_id='old-terminal'",
        "UPDATE scheduler_outbox SET body_scrubbed_at=clock_timestamp() WHERE delivery_id='old-event'",
        "INSERT INTO scheduler_audit(namespace,tenant,provider,effective_user,job_id,actor,action,reason) VALUES ('sample','tenant','provider','user','old-terminal','maintenance','job-payload-scrubbed','retention')",
    ] {
        assert!(
            sqlx::query(statement).execute(pool).await.is_err(),
            "{statement}"
        );
    }
    let mut request = command(RetentionClass::TerminalJobPayload, 100);
    request.window = RetentionWindow::new(Duration::from_secs(3600))?;
    assert_eq!(
        PostgresRetentionRepository::new(pool.clone())
            .scrub(&request)
            .await?
            .examined,
        0
    );
    // Trigger covers legacy UPDATE statements that know nothing about retention.
    sqlx::query("UPDATE scheduler_jobs SET state='failed' WHERE job_id='old-active'")
        .execute(pool)
        .await?;
    let row = sqlx::query(
        "SELECT terminal_at,clock_timestamp() AS now FROM scheduler_jobs WHERE job_id='old-active'",
    )
    .fetch_one(pool)
    .await?;
    assert!(
        row.get::<chrono::DateTime<chrono::Utc>, _>("terminal_at")
            <= row.get::<chrono::DateTime<chrono::Utc>, _>("now")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn dropped_pass_rolls_back_content_and_audit_and_can_be_replayed() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    terminal(pool, &job("a")).await?;
    publish(pool).await?;
    // An advisory lock gates audit after the payload UPDATE, without timing sleeps.
    let mut blocker = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(884001)")
        .execute(&mut *blocker)
        .await?;
    sqlx::raw_sql("CREATE FUNCTION gate_retention() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.action='job-payload-scrubbed' THEN PERFORM pg_advisory_xact_lock(884001); END IF; RETURN NEW; END $$; CREATE TRIGGER gate_retention BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION gate_retention();").execute(pool).await?;
    let repository = PostgresRetentionRepository::new(pool.clone());
    let request = command(RetentionClass::TerminalJobPayload, 1);
    let mut pass = Box::pin(repository.scrub(&request));
    tokio::select! {
        result=&mut pass => panic!("pass should wait in audit: {result:?}"),
        result=support::postgres::wait_for_lock_waiter(&mut blocker) => result?,
    }
    drop(pass);
    blocker.rollback().await?;
    // Await a fresh row lock: dropped SQLx transaction cleanup must complete.
    let mut verification = pool.begin().await?;
    let row = sqlx::query(
        "SELECT payload_bytes,payload_scrubbed_at FROM scheduler_jobs WHERE job_id='a' FOR UPDATE",
    )
    .fetch_one(&mut *verification)
    .await?;
    assert_eq!(
        row.get::<Option<Vec<u8>>, _>("payload_bytes"),
        Some(vec![1, 2, 3])
    );
    assert!(
        row.get::<Option<chrono::DateTime<chrono::Utc>>, _>("payload_scrubbed_at")
            .is_none()
    );
    verification.rollback().await?;
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action='job-payload-scrubbed'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(audits, 0);
    assert_eq!(repository.scrub(&request).await?.scrubbed, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn deep_candidate_pages_use_timestamp_id_index_bounds_with_generic_plans() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues(namespace,tenant,provider,effective_user,weight,next_sequence) VALUES ('sample','tenant','provider','user',1,20001)").execute(pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs(job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,state,expires_at) SELECT 'job-'||lpad(n::text,5,'0'),'sample','tenant','provider','user',n,'request',1,'inline',1,'abc'::bytea,'succeeded',clock_timestamp()+interval '1 hour' FROM generate_series(1,20000) n").execute(pool).await?;
    sqlx::query("UPDATE scheduler_jobs SET terminal_at='2026-01-01'")
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body,published_at) SELECT job_id,job_id,1,'job.succeeded',1,'abc'::bytea,'2026-01-01' FROM scheduler_jobs").execute(pool).await?;
    sqlx::raw_sql("ANALYZE scheduler_jobs; ANALYZE scheduler_outbox;")
        .execute(pool)
        .await?;
    let mut connection = pool.acquire().await?;
    sqlx::query("SET plan_cache_mode=force_generic_plan")
        .execute(&mut *connection)
        .await?;
    for (name, query, index) in [
        (
            "jobs",
            include_str!("../src/retention/sql/job_candidates.sql"),
            "scheduler_jobs_retention",
        ),
        (
            "outbox",
            include_str!("../src/retention/sql/outbox_candidates.sql"),
            "scheduler_outbox_retention",
        ),
    ] {
        sqlx::query(&format!(
            "PREPARE retention_{name} (timestamptz,bigint,timestamptz,text,bigint) AS {query}"
        ))
        .execute(&mut *connection)
        .await?;
        let rows=sqlx::query(&format!("EXPLAIN (ANALYZE,BUFFERS) EXECUTE retention_{name} ('2026-12-01',1,'2026-01-01','job-19990',3)")).fetch_all(&mut *connection).await?;
        let plan = rows
            .iter()
            .map(|r| r.get::<String, _>(0))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(plan.contains(index), "{plan}");
        assert!(
            plan.contains("Index Cond:") && plan.contains("ROW("),
            "{plan}"
        );
        assert!(!plan.contains("Rows Removed by Filter"), "{plan}");
        println!("retention {name} generic deep-prefix plan:\n{plan}");
    }
    Ok(())
}

use std::sync::{Arc, atomic::Ordering};
use support::transaction_retry::{Samples, calls, inject, policy, snapshot};
async fn retry_fixture() -> Result<(PostgresFixture, [NewJob; 2]), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    seed(&f.pool).await?;
    let first = job("a");
    let mut second = job("b");
    second.payload = JobPayload::Reference {
        version: NonZeroU16::new(2).unwrap(),
        key: PayloadReferenceId::new("object/x")?,
    };
    terminal(&f.pool, &first).await?;
    terminal(&f.pool, &second).await?;
    publish(&f.pool).await?;
    sqlx::raw_sql("UPDATE scheduler_jobs SET terminal_at=clock_timestamp()-interval '2 hours'; UPDATE scheduler_outbox SET published_at=clock_timestamp()-interval '2 hours'").execute(&f.pool).await?;
    Ok((f, [first, second]))
}
async fn inject_second(
    f: &PostgresFixture,
    class: RetentionClass,
    failures: u16,
) -> Result<(), sqlx::Error> {
    let sql = match class {
        RetentionClass::TerminalJobPayload => {
            "SELECT job_id FROM scheduler_jobs ORDER BY terminal_at,job_id OFFSET 1 LIMIT 1"
        }
        RetentionClass::PublishedOutboxBody => {
            "SELECT job_id FROM scheduler_outbox ORDER BY published_at,delivery_id OFFSET 1 LIMIT 1"
        }
    };
    let second: String = sqlx::query_scalar(sql).fetch_one(&f.pool).await?;
    assert!(["a", "b"].contains(&second.as_str()));
    sqlx::raw_sql(&format!("CREATE SEQUENCE outcome_retry_calls; CREATE SEQUENCE retention_first_calls; CREATE FUNCTION retention_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.job_id='{second}' THEN IF nextval('outcome_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE='40001'; END IF; ELSE PERFORM nextval('retention_first_calls'); END IF; RETURN NEW; END $$; CREATE TRIGGER retention_retry_fault BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION retention_retry_fault()")) .execute(&f.pool).await?;
    Ok(())
}

// The two retention classes and each fault need independent tables and
// triggers, including when a dedicated database URL is used for one test.
macro_rules! retry_case {
    ($name:ident, $scenario:ident $(, $arg:expr)*) => {
        mod $name {
            use super::*;

            #[tokio::test]
            #[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
            async fn terminal_job_payload() -> TestResult {
                $scenario(RetentionClass::TerminalJobPayload $(, $arg)*).await
            }

            #[tokio::test]
            #[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
            async fn published_outbox_body() -> TestResult {
                $scenario(RetentionClass::PublishedOutboxBody $(, $arg)*).await
            }
        }
    };
}

retry_case!(
    retention_abort_retries_the_entire_atomic_prefix_with_one_audit_per_scrub,
    retry_atomic_prefix
);

async fn retry_atomic_prefix(class: RetentionClass) -> TestResult {
    let (f, jobs) = retry_fixture().await?;
    inject_second(&f, class, 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 3, Duration::from_millis(1)),
    );
    let retained = retained_state(&f.pool).await?;
    let cmd = command(class, 2);
    let result = repo.scrub(&cmd).await?;
    assert_eq!(
        (
            result.examined,
            result.scrubbed,
            result.skipped,
            result.removed_bytes
        ),
        (
            2,
            2,
            0,
            if class == RetentionClass::TerminalJobPayload {
                11
            } else {
                4
            }
        )
    );
    let cursor = result.next.unwrap();
    let expected_id:String=match class {
            RetentionClass::TerminalJobPayload=>"b".into(),
            RetentionClass::PublishedOutboxBody=>sqlx::query_scalar("SELECT delivery_id FROM scheduler_outbox ORDER BY published_at DESC,delivery_id DESC LIMIT 1").fetch_one(&f.pool).await?,
        };
    assert_eq!(cursor.id.as_str(), expected_id);
    assert_eq!(retained_state(&f.pool).await?, retained);
    assert_eq!(calls(&f).await?, 2);
    let first_attempts: i64 = sqlx::query_scalar("SELECT last_value FROM retention_first_calls")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(first_attempts, 2);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    let audits:Vec<(String,String,i64,i64)>=sqlx::query_as("SELECT actor,reason,retention_window_us,retention_removed_bytes FROM scheduler_audit WHERE retention_window_us IS NOT NULL ORDER BY job_id").fetch_all(&f.pool).await?;
    assert_eq!(audits.len(), 2);
    assert!(
        audits
            .iter()
            .all(|(actor, reason, window, _)| actor == "maintenance"
                && reason == "retention-policy"
                && *window == 1)
    );
    assert_eq!(
        audits.iter().map(|(_, _, _, bytes)| bytes).sum::<i64>(),
        result.removed_bytes as i64
    );
    for job in &jobs {
        assert_eq!(
            PostgresAdmissionRepository::new(f.pool.clone())
                .admit(job)
                .await?,
            AdmissionOutcome::AlreadyPresent
        );
    }
    let committed = snapshot(&f).await?;
    let mut next = cmd.clone();
    next.after = Some(cursor);
    assert_eq!(repo.scrub(&next).await?.examined, 0);
    assert_eq!(repo.scrub(&cmd).await?.examined, 0);
    assert_eq!(snapshot(&f).await?, committed);
    Ok(())
}

retry_case!(
    retention_retry_exhaustion_preserves_all_state,
    retry_refusal,
    "40001",
    true,
    2,
    1
);
retry_case!(
    retention_nonretryable_error_preserves_all_state,
    retry_refusal,
    "23505",
    true,
    1,
    0
);
retry_case!(
    retention_legacy_deadlock_preserves_all_state,
    retry_refusal,
    "40P01",
    false,
    1,
    0
);

async fn retry_refusal(
    class: RetentionClass,
    state: &str,
    configured: bool,
    count: i64,
    sampled: usize,
) -> TestResult {
    let (f, _) = retry_fixture().await?;
    if state == "40001" {
        inject_second(&f, class, 10).await?;
    } else {
        inject(&f, "audit", state, 10).await?;
    }
    let samples = Arc::new(Samples::default());
    let repo = if configured {
        PostgresRetentionRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 2, Duration::from_millis(1)),
        )
    } else {
        PostgresRetentionRepository::new(f.pool.clone())
    };
    let before = snapshot(&f).await?;
    assert_eq!(
        repo.scrub(&command(class, 2)).await,
        Err(RetentionError::Unavailable)
    );
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(calls(&f).await?, count);
    assert_eq!(samples.calls.load(Ordering::SeqCst), sampled);
    Ok(())
}

retry_case!(retention_invalid_cursor_preserves_all_state, invalid_cursor);

async fn invalid_cursor(class: RetentionClass) -> TestResult {
    let (f, _) = retry_fixture().await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(1)),
    );
    let mut cmd = command(class, 2);
    cmd.after = Some(RetentionCursor {
        sweep_started_at: UNIX_EPOCH + Duration::from_secs(253_402_300_799),
        since: UNIX_EPOCH + Duration::from_nanos(1),
        id: RetentionRecordId::new("cursor")?,
    });
    let before = snapshot(&f).await?;
    assert_eq!(repo.scrub(&cmd).await, Err(RetentionError::InvalidCursor));
    assert_eq!(snapshot(&f).await?, before);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    Ok(())
}

retry_case!(
    retention_competing_pass_does_not_report_aborted_scrubs,
    backoff,
    false
);
retry_case!(
    retention_backoff_drop_does_not_report_aborted_scrubs,
    backoff,
    true
);

async fn backoff(class: RetentionClass, drop_future: bool) -> TestResult {
    let (f, _) = retry_fixture().await?;
    inject_second(&f, class, 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let before = snapshot(&f).await?;
    let cmd = command(class, 2);
    let mut future = repo.scrub(&cmd);
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    assert_eq!(snapshot(&f).await?, before);
    if drop_future {
        drop(future);
        tokio::time::sleep(Duration::from_millis(550)).await;
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 1);
    } else {
        assert_eq!(
            PostgresRetentionRepository::new(f.pool.clone())
                .scrub(&cmd)
                .await?
                .scrubbed,
            2
        );
        let committed = snapshot(&f).await?;
        let result = future.await?;
        assert_eq!(
            (
                result.examined,
                result.scrubbed,
                result.skipped,
                result.removed_bytes
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(result.next, None);
        assert_eq!(snapshot(&f).await?, committed);
    }
    Ok(())
}

retry_case!(
    retention_retry_rechecks_new_blockers_after_backoff,
    recheck_prefix,
    false
);
retry_case!(
    retention_retry_rechecks_locked_prefix_after_backoff,
    recheck_prefix,
    true
);

async fn recheck_prefix(class: RetentionClass, locked: bool) -> TestResult {
    let (f, _) = retry_fixture().await?;
    inject(&f, "audit", "40P01", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(500)),
    );
    let cmd = command(class, 2);
    let mut future = repo.scrub(&cmd);
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    let mut guard = f.pool.begin().await?;
    if locked {
        let sql = match class {
            RetentionClass::TerminalJobPayload => {
                "SELECT job_id FROM scheduler_jobs WHERE job_id='a' FOR UPDATE"
            }
            RetentionClass::PublishedOutboxBody => {
                "SELECT delivery_id FROM scheduler_outbox WHERE job_id='a' FOR UPDATE"
            }
        };
        sqlx::query(sql).execute(&mut *guard).await?;
    } else {
        // Fixture controls create blockers after discovery/abort. This
        // is not a public unpublish or claim-creation command.
        let sql = match class {
            RetentionClass::TerminalJobPayload => "UPDATE scheduler_outbox SET published_at=NULL",
            RetentionClass::PublishedOutboxBody => {
                "UPDATE scheduler_outbox SET claim_expires_at=clock_timestamp()+interval '1 hour'"
            }
        };
        sqlx::query(sql).execute(&mut *guard).await?;
        guard.commit().await?;
        guard = f.pool.begin().await?;
    }
    let result = future.await?;
    assert_eq!(
        (result.examined, result.scrubbed, result.skipped),
        (2, u16::from(locked), if locked { 1 } else { 2 })
    );
    assert!(result.next.is_some());
    let audits: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE retention_window_us IS NOT NULL",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(audits, i64::from(locked));
    guard.rollback().await?;
    if locked {
        assert_eq!(repo.scrub(&cmd).await?.scrubbed, 1);
    }
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

retry_case!(
    retention_retry_uses_fresh_database_age_cutoff,
    retry_age_cutoff
);

async fn retry_age_cutoff(class: RetentionClass) -> TestResult {
    let (f, _) = retry_fixture().await?;
    inject(&f, "audit", "40001", 1).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresRetentionRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(700)),
    );
    let mut cmd = command(class, 2);
    cmd.window = RetentionWindow::new(Duration::from_secs(3600))?;
    let mut future = repo.scrub(&cmd);
    tokio::select! {r=&mut future=>panic!("unexpected {r:?}"),r=tokio::time::timeout(Duration::from_secs(5),samples.sampled.notified())=>{r?;}}
    // Put b's cutoff after the aborted transaction's observed time and
    // before the fresh attempt. Reusing the old time must omit b.
    let sql = match class {
        RetentionClass::TerminalJobPayload => {
            "UPDATE scheduler_jobs SET terminal_at=clock_timestamp()-interval '3599.8 seconds' WHERE job_id='b'"
        }
        RetentionClass::PublishedOutboxBody => {
            "UPDATE scheduler_outbox SET published_at=clock_timestamp()-interval '3599.8 seconds' WHERE job_id='b'"
        }
    };
    sqlx::query(sql).execute(&f.pool).await?;
    let result = future.await?;
    assert_eq!(
        (result.examined, result.scrubbed, result.skipped),
        (2, 2, 0)
    );
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn full_pages_of_new_work_cannot_postpone_revisiting_a_skipped_payload() -> TestResult {
    let fixture = PostgresFixture::start().await?;
    let pool = &fixture.pool;
    migrate_postgres(pool).await?;
    seed(pool).await?;
    terminal(pool, &job("blocked")).await?;
    terminal(pool, &job("ready")).await?;
    sqlx::query("UPDATE scheduler_outbox SET published_at=clock_timestamp() WHERE job_id='ready'")
        .execute(pool)
        .await?;
    let repo = PostgresRetentionRepository::new(pool.clone());
    let mut request = command(RetentionClass::TerminalJobPayload, 1);
    let first = repo.scrub(&request).await?;
    assert_eq!(first.skipped, 1);
    let start = first.next.as_ref().unwrap().sweep_started_at;
    request.after = first.next;
    terminal(pool, &job("later")).await?;
    publish(pool).await?;
    let next = repo.scrub(&request).await?;
    assert_eq!(next.scrubbed, 1);
    assert_eq!(next.next.as_ref().unwrap().sweep_started_at, start);
    request.after = next.next;
    terminal(pool, &job("newest")).await?;
    publish(pool).await?;
    let end = repo.scrub(&request).await?;
    assert_eq!(end.examined, 0);
    assert!(end.next.is_none());
    request.after = end.next;
    let revisit = repo.scrub(&request).await?;
    assert_eq!(revisit.scrubbed, 1);
    assert_eq!(revisit.next.unwrap().id.as_str(), "blocked");
    Ok(())
}

// PostgreSQL's first finite timestamp is Julian day zero at midnight UTC.
#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn retention_accepts_the_first_finite_cutoff_and_rejects_underflow() -> TestResult {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    let earliest: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT 'J0'::timestamp AT TIME ZONE 'UTC'")
            .fetch_one(&f.pool)
            .await?;
    let Some(earliest) =
        UNIX_EPOCH.checked_sub(Duration::from_secs(earliest.timestamp().unsigned_abs()))
    else {
        // Some platforms cannot construct a SystemTime this far before 1970.
        return Ok(());
    };
    let window = Duration::from_secs(36_500 * 86_400);
    let repo = PostgresRetentionRepository::new(f.pool.clone());
    for class in [
        RetentionClass::TerminalJobPayload,
        RetentionClass::PublishedOutboxBody,
    ] {
        let mut cmd = command(class, 1);
        cmd.window = RetentionWindow::new(window)?;
        let first = RetentionCursor {
            sweep_started_at: earliest + window,
            since: earliest,
            id: RetentionRecordId::new("first")?,
        };
        cmd.after = Some(first.clone());
        assert_eq!(repo.scrub(&cmd).await?.examined, 0);
        cmd.after = Some(RetentionCursor {
            sweep_started_at: first.sweep_started_at - Duration::from_micros(1),
            ..first
        });
        assert_eq!(repo.scrub(&cmd).await, Err(RetentionError::InvalidCursor));
    }
    Ok(())
}

#[tokio::test]
async fn invalid_retention_dates_are_refused_even_with_a_closed_pool() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let repo = PostgresRetentionRepository::new(pool);
    let mut cmd = command(RetentionClass::TerminalJobPayload, 1);
    cmd.window = RetentionWindow::new(Duration::from_secs(36_500 * 86_400))?;
    // The maximum window pushes a 4700 BC anchor below the PostgreSQL minimum.
    let ancient = chrono::NaiveDate::from_ymd_opt(-4699, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let before_epoch = |seconds| UNIX_EPOCH.checked_sub(Duration::from_secs(seconds));
    for (sweep_started_at, since) in [
        before_epoch(ancient.timestamp().unsigned_abs()).map(|t| (t, UNIX_EPOCH)),
        before_epoch(211_000_000_000).map(|t| (UNIX_EPOCH, t)),
        Some((UNIX_EPOCH + Duration::from_nanos(100), UNIX_EPOCH)),
    ]
    .into_iter()
    .flatten()
    {
        cmd.after = Some(RetentionCursor {
            sweep_started_at,
            since,
            id: RetentionRecordId::new("cursor")?,
        });
        assert_eq!(repo.scrub(&cmd).await, Err(RetentionError::InvalidCursor));
    }
    cmd.after = None;
    assert_eq!(repo.scrub(&cmd).await, Err(RetentionError::Unavailable));
    Ok(())
}
