mod support {
    pub mod postgres;
}

use std::{
    num::NonZeroU16,
    time::{Duration, SystemTime},
};

use sqlx::Row;
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, ApplicationReferenceId, ErrorCode, EventType, JobId, OutboxLimits, QuarantineCommand,
    QuarantineError, QuarantineEvent, QuarantineOutcome, QuarantineRepository, ReleaseOutcome,
};
use wdrr_scheduler_postgres::{PostgresQuarantineRepository, migrate_postgres};

fn command(id: &str) -> QuarantineCommand {
    QuarantineCommand {
        job_id: JobId::new(id).unwrap(),
        actor: ActorId::new("operator").unwrap(),
        reason: ErrorCode::new("review").unwrap(),
    }
}

fn event() -> QuarantineEvent {
    QuarantineEvent {
        event_type: EventType::new("job.sidelined").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1, 2],
    }
}

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 2)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 2)")
        .execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 3, 1, 1, 2)")
        .execute(&fixture.pool).await?;
    for sequence in 1_i64..=2 {
        sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', 'user', $2, $1, 1, 'inline', 1, '\\x01'::bytea, clock_timestamp() + interval '1 hour')")
            .bind(format!("job-{sequence}")).bind(sequence).execute(&fixture.pool).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn quarantine_advances_fifo_and_release_appends_one_successor()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresQuarantineRepository::new(fixture.pool.clone());
    let source = command("job-1");
    let limits = OutboxLimits::new(128).unwrap();
    assert!(matches!(
        repository.quarantine(&source, &event(), limits).await?,
        QuarantineOutcome::Sidelined { .. }
    ));
    assert!(matches!(
        repository.quarantine(&source, &event(), limits).await?,
        QuarantineOutcome::AlreadySidelined { .. }
    ));
    let queue = sqlx::query("SELECT pending_count, head_sequence, next_sequence FROM scheduler_user_queues WHERE effective_user = 'user'").fetch_one(&fixture.pool).await?;
    assert_eq!(queue.get::<i64, _>("pending_count"), 1);
    assert_eq!(queue.get::<i64, _>("head_sequence"), 2);
    assert_eq!(queue.get::<i64, _>("next_sequence"), 3);
    let successor = JobId::new("job-3")?;
    let deadline = SystemTime::now() + Duration::from_secs(3600);
    let reference = ApplicationReferenceId::new("released-request")?;
    assert_eq!(
        repository
            .release(&source, &successor, &reference, deadline)
            .await?,
        ReleaseOutcome::Released
    );
    assert_eq!(
        repository
            .release(&source, &successor, &reference, deadline)
            .await?,
        ReleaseOutcome::AlreadyReleased
    );
    let other_reference = ApplicationReferenceId::new("different-request")?;
    assert_eq!(
        repository
            .release(&source, &successor, &other_reference, deadline)
            .await?,
        ReleaseOutcome::ConflictingJobId
    );
    let queue = sqlx::query("SELECT pending_count, head_sequence, next_sequence FROM scheduler_user_queues WHERE effective_user = 'user'").fetch_one(&fixture.pool).await?;
    assert_eq!(queue.get::<i64, _>("pending_count"), 2);
    assert_eq!(queue.get::<i64, _>("head_sequence"), 2);
    assert_eq!(queue.get::<i64, _>("next_sequence"), 4);
    let linked = sqlx::query("SELECT state, user_sequence, quarantine_source_job_id, application_reference, payload_bytes FROM scheduler_jobs WHERE job_id = 'job-3'").fetch_one(&fixture.pool).await?;
    assert_eq!(linked.get::<&str, _>("state"), "pending");
    assert_eq!(linked.get::<i64, _>("user_sequence"), 3);
    assert_eq!(linked.get::<&str, _>("quarantine_source_job_id"), "job-1");
    assert_eq!(
        linked.get::<&str, _>("application_reference"),
        "released-request"
    );
    assert_eq!(linked.get::<Vec<u8>, _>("payload_bytes"), vec![1]);
    let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT pending_count FROM scheduler_partitions), (SELECT pending_count FROM scheduler_capacity)").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (2, 2));
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 1);
    let audits: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(audits, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn quarantine_rolls_back_on_oversized_event_and_rejects_early_release()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresQuarantineRepository::new(fixture.pool.clone());
    let source = command("job-1");
    let successor = JobId::new("job-3")?;
    let reference = ApplicationReferenceId::new("released-request")?;
    assert_eq!(
        repository
            .release(
                &source,
                &successor,
                &reference,
                SystemTime::now() + Duration::from_secs(3600)
            )
            .await?,
        ReleaseOutcome::NotSidelined
    );
    assert_eq!(
        repository
            .quarantine(&source, &event(), OutboxLimits::new(1)?)
            .await,
        Err(QuarantineError::BodyTooLarge)
    );
    let state: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(state, "pending");
    let count: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(count, 2);
    sqlx::query(
        "UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', claimed_at = clock_timestamp(), lease_token = 'token', \
         lease_expires_at = clock_timestamp() + interval '10 minutes', \
         handoff_expires_at = clock_timestamp() + interval '1 minute' WHERE job_id = 'job-1'",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository
            .quarantine(&source, &event(), OutboxLimits::new(128)?)
            .await?,
        QuarantineOutcome::Leased
    );
    Ok(())
}
