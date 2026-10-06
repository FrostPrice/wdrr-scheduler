mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    ActorId, CancellationCommand, CancellationError, CancellationEvent, CancellationOutcome,
    CancellationRepository, ErrorCode, EventType, JobId, OutboxLimits,
};
use wdrr_scheduler_postgres::{PostgresCancellationRepository, migrate_postgres};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 4)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 2, 2, 4, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'user', 4, 1, 1, 3, 1, true), \
         ('sample', 'tenant', 'provider', 'leased-user', 2, 1, 1, 1, 0, false)",
    )
    .execute(&fixture.pool)
    .await?;
    for sequence in 1_i64..=3 {
        sqlx::query(
            "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
             user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
             state, expires_at) VALUES ($1, 'sample', 'tenant', 'provider', 'user', $2, \
             $1, 1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
        ).bind(format!("job-{sequence}")).bind(sequence).execute(&fixture.pool).await?;
    }
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at, attempt_started_at, previous_attempts) \
         VALUES ('job-leased', 'sample', 'tenant', 'provider', 'leased-user', 1, 'request-leased', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token', clock_timestamp() - interval '1 minute', \
         clock_timestamp() + interval '10 minutes', clock_timestamp() + interval '1 minute', \
         clock_timestamp() - interval '1 minute', 1)",
    ).execute(&fixture.pool).await?;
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
async fn cancellation_advances_only_the_current_head_and_requests_leased_work_once()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    let event = event();
    let limits = OutboxLimits::new(2)?;
    let nonhead = repository.cancel(&command("job-2"), &event, limits).await?;
    assert!(matches!(nonhead, CancellationOutcome::Cancelled { .. }));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (2, Some(1)));
    let head_command = command("job-1");
    let (a, b) = tokio::join!(
        repository.cancel(&head_command, &event, limits),
        repository.cancel(&head_command, &event, limits),
    );
    let outcomes = [a?, b?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::Cancelled { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::AlreadyCancelled { .. }))
            .count(),
        1
    );
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(3)));
    assert_eq!(
        repository
            .cancel(&command("job-leased"), &event, limits)
            .await?,
        CancellationOutcome::Requested
    );
    assert_eq!(
        repository
            .cancel(&command("job-leased"), &event, limits)
            .await?,
        CancellationOutcome::AlreadyRequested
    );
    let leased: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token FROM scheduler_jobs WHERE job_id = 'job-leased'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(leased, ("leased".into(), true, Some("token".into())));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (2, 1, 2));
    let outbox: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(outbox, 2);
    let audit: Vec<(String, String)> =
        sqlx::query_as("SELECT action, reason FROM scheduler_audit ORDER BY audit_id")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(
        audit,
        vec![
            ("job_cancelled".into(), "requested".into()),
            ("job_cancelled".into(), "requested".into()),
            ("cancellation_requested".into(), "requested".into()),
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn outbox_failure_rolls_back_unleased_cancellation() -> Result<(), Box<dyn std::error::Error>>
{
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    assert_eq!(
        repository
            .cancel(&command("job-1"), &event(), OutboxLimits::new(1)?)
            .await,
        Err(CancellationError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_cancel_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_cancel_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_cancel_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository
            .cancel(&command("job-1"), &event(), OutboxLimits::new(2)?)
            .await,
        Err(CancellationError::Unavailable)
    );
    let job: (String, i64) = sqlx::query_as(
        "SELECT state, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("pending".into(), 0));
    let counters: (i64, i64) = sqlx::query_as(
        "SELECT p.pending_count, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (4, 4));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn unstarted_lease_cancels_immediately_and_releases_reservations_once()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    sqlx::query("UPDATE scheduler_capacity SET pending_count = pending_count + 2")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "UPDATE scheduler_partitions SET pending_count = pending_count + 2, \
         in_flight = in_flight + 1, unstarted = unstarted + 1",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'unstarted-user', 3, 1, 1, 2)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at) VALUES \
         ('job-unstarted', 'sample', 'tenant', 'provider', 'unstarted-user', 1, 'request-u1', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token-u1', clock_timestamp(), clock_timestamp() + interval '10 minutes', \
         clock_timestamp() + interval '1 minute'), \
         ('job-after', 'sample', 'tenant', 'provider', 'unstarted-user', 2, 'request-u2', 1, \
         'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour', \
         NULL, NULL, NULL, NULL, NULL)",
    )
    .execute(&fixture.pool)
    .await?;
    let repository = PostgresCancellationRepository::new(fixture.pool.clone());
    let command = command("job-unstarted");
    let event = event();
    assert_eq!(
        repository
            .cancel(&command, &event, OutboxLimits::new(1)?)
            .await,
        Err(CancellationError::BodyTooLarge)
    );
    let before: (String, Option<String>, i32) = sqlx::query_as(
        "SELECT j.state, j.lease_token, p.unstarted FROM scheduler_jobs j \
         CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-unstarted'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(before, ("leased".into(), Some("token-u1".into()), 1));
    let (first, second) = tokio::join!(
        repository.cancel(&command, &event, OutboxLimits::new(2)?),
        repository.cancel(&command, &event, OutboxLimits::new(2)?),
    );
    let outcomes = [first?, second?];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::Cancelled { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, CancellationOutcome::AlreadyCancelled { .. }))
            .count(),
        1
    );
    let job: (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT state, lease_token, lease_owner FROM scheduler_jobs WHERE job_id = 'job-unstarted'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("cancelled".into(), None, None));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'unstarted-user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (5, 1, 0, 5));
    let outbox: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-unstarted'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(outbox, 1);
    Ok(())
}
