mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, CancellationCommand, CancellationEvent, CancellationOutcome, CancellationRepository,
    ErrorCode, EventType, JobId, LeasedCancellationError, LeasedCancellationRecoveryRepository,
    OutboxLimits,
};
use wdrr_scheduler_postgres::{
    PostgresCancellationRepository, PostgresLeasedCancellationRecoveryRepository, migrate_postgres,
};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 3)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight, unstarted) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 3, 2, 3, 2, 1)",
    ).execute(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'started-user', 3, 1, 1, 2, 1, true), \
         ('sample', 'tenant', 'provider', 'unstarted-user', 2, 1, 1, 1, 1, true)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at, attempt_started_at, previous_attempts) \
         VALUES ('job-started', 'sample', 'tenant', 'provider', 'started-user', 1, 'request-1', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token-started', clock_timestamp() - interval '4 minutes', \
         clock_timestamp() - interval '1 minute', clock_timestamp() - interval '3 minutes', \
         clock_timestamp() - interval '3 minutes', 1), \
         ('job-unstarted', 'sample', 'tenant', 'provider', 'unstarted-user', 1, 'request-3', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token-unstarted', clock_timestamp() - interval '4 minutes', \
         clock_timestamp() + interval '1 minute', clock_timestamp() - interval '3 minutes', NULL, 0)",
    ).execute(&fixture.pool).await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at) VALUES ('job-next', 'sample', 'tenant', 'provider', 'started-user', 2, \
         'request-2', 1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

fn command(id: &str) -> CancellationCommand {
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
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn requested_leases_terminalize_once_after_expiry_and_release_both_reservation_kinds()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let command_repo = PostgresCancellationRepository::new(fixture.pool.clone());
    let reaper = PostgresLeasedCancellationRecoveryRepository::new(fixture.pool.clone());
    let event = event();
    let limits = OutboxLimits::new(2)?;
    assert_eq!(
        command_repo
            .cancel(&command("job-started"), &event, limits)
            .await?,
        CancellationOutcome::Requested
    );
    // A request persisted by an older version remains recoverable. New
    // commands terminalize an unstarted lease immediately.
    sqlx::query(
        "UPDATE scheduler_jobs SET handoff_displaced = true, cancellation_requested = true WHERE job_id = 'job-unstarted'",
    )
    .execute(&fixture.pool)
    .await?;
    let (a, b) = tokio::join!(
        reaper.recover_requested(NonZeroU16::new(2).unwrap(), &event, limits),
        reaper.recover_requested(NonZeroU16::new(2).unwrap(), &event, limits),
    );
    let a = a?;
    let b = b?;
    assert_eq!(a.cancelled.len() + b.cancelled.len(), 1);
    assert_eq!(
        a.cancelled
            .first()
            .or_else(|| b.cancelled.first())
            .unwrap()
            .job_id
            .as_str(),
        "job-started"
    );
    let unstarted: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token FROM scheduler_jobs WHERE job_id = 'job-unstarted'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(
        unstarted,
        ("leased".into(), true, Some("token-unstarted".into()))
    );
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'started-user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    sqlx::query("UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-unstarted'")
        .execute(&fixture.pool).await?;
    let second = reaper
        .recover_requested(NonZeroU16::new(2).unwrap(), &event, limits)
        .await?;
    assert_eq!(second.cancelled.len(), 1);
    assert_eq!(second.cancelled[0].job_id.as_str(), "job-unstarted");
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 0, 1));
    let outbox: Vec<(String, String, Vec<u8>)> =
        sqlx::query_as("SELECT job_id, event_type, body FROM scheduler_outbox ORDER BY job_id")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(
        outbox,
        vec![
            ("job-started".into(), "job.cancelled".into(), vec![7, 8]),
            ("job-unstarted".into(), "job.cancelled".into(), vec![7, 8]),
        ]
    );
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'leased_job_cancelled'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn outbox_failure_rolls_back_requested_lease_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let command_repo = PostgresCancellationRepository::new(fixture.pool.clone());
    let reaper = PostgresLeasedCancellationRecoveryRepository::new(fixture.pool.clone());
    let event = event();
    assert_eq!(
        command_repo
            .cancel(&command("job-started"), &event, OutboxLimits::new(2)?)
            .await?,
        CancellationOutcome::Requested
    );
    assert_eq!(
        reaper
            .recover_requested(NonZeroU16::new(1).unwrap(), &event, OutboxLimits::new(1)?)
            .await,
        Err(LeasedCancellationError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_cancel_recovery_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_cancel_recovery_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_cancel_recovery_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        reaper
            .recover_requested(NonZeroU16::new(1).unwrap(), &event, OutboxLimits::new(2)?)
            .await,
        Err(LeasedCancellationError::Unavailable)
    );
    let job: (String, bool, Option<String>, i64) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token, transition_version FROM scheduler_jobs \
         WHERE job_id = 'job-started'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        job,
        ("leased".into(), true, Some("token-started".into()), 0)
    );
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (3, 2, 1, 3));
    Ok(())
}
