mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    EventType, LeasedExpiryError, LeasedExpiryEvent, LeasedExpiryRepository, OutboxLimits,
};
use wdrr_scheduler_postgres::{PostgresLeasedExpiryRepository, migrate_postgres};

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
         'inline', 1, ''::bytea, 'leased', clock_timestamp() - interval '2 minutes', \
         'worker', 'token-started', clock_timestamp() - interval '4 minutes', \
         clock_timestamp() - interval '1 minute', clock_timestamp() - interval '3 minutes', \
         clock_timestamp() - interval '3 minutes', 1), \
         ('job-unstarted', 'sample', 'tenant', 'provider', 'unstarted-user', 1, 'request-3', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() - interval '2 minutes', \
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

fn event() -> LeasedExpiryEvent {
    LeasedExpiryEvent {
        event_type: EventType::new("job.expired").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn leased_deadline_waits_for_lease_then_releases_started_and_unstarted_reservations()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repo = PostgresLeasedExpiryRepository::new(fixture.pool.clone());
    let event = event();
    let limits = OutboxLimits::new(2)?;
    let (a, b) = tokio::join!(
        repo.expire_due(NonZeroU16::new(2).unwrap(), &event, limits),
        repo.expire_due(NonZeroU16::new(2).unwrap(), &event, limits),
    );
    let a = a?;
    let b = b?;
    assert_eq!(a.expired.len() + b.expired.len(), 1);
    assert_eq!(
        a.expired
            .first()
            .or_else(|| b.expired.first())
            .unwrap()
            .job_id
            .as_str(),
        "job-started"
    );
    let unstarted: (String, Option<String>) = sqlx::query_as(
        "SELECT state, lease_token FROM scheduler_jobs WHERE job_id = 'job-unstarted'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(unstarted, ("leased".into(), Some("token-unstarted".into())));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'started-user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    sqlx::query("UPDATE scheduler_jobs SET handoff_displaced = true, lease_expires_at = clock_timestamp() - interval '1 second' WHERE job_id = 'job-unstarted'")
        .execute(&fixture.pool).await?;
    let second = repo
        .expire_due(NonZeroU16::new(2).unwrap(), &event, limits)
        .await?;
    assert_eq!(second.expired.len(), 1);
    assert_eq!(second.expired[0].job_id.as_str(), "job-unstarted");
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 0, 1));
    let empty: (i64, Option<i64>, i64, bool) = sqlx::query_as(
        "SELECT pending_count, head_sequence, deficit, visit_funded FROM scheduler_user_queues \
         WHERE effective_user = 'unstarted-user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(empty, (0, None, 0, false));
    let outbox: Vec<(String, String, Vec<u8>)> =
        sqlx::query_as("SELECT job_id, event_type, body FROM scheduler_outbox ORDER BY job_id")
            .fetch_all(&fixture.pool)
            .await?;
    assert_eq!(
        outbox,
        vec![
            ("job-started".into(), "job.expired".into(), vec![7, 8]),
            ("job-unstarted".into(), "job.expired".into(), vec![7, 8]),
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn outbox_failure_rolls_back_leased_expiry() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repo = PostgresLeasedExpiryRepository::new(fixture.pool.clone());
    assert_eq!(
        repo.expire_due(NonZeroU16::new(1).unwrap(), &event(), OutboxLimits::new(1)?)
            .await,
        Err(LeasedExpiryError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_leased_expiry_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_leased_expiry_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_leased_expiry_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repo.expire_due(NonZeroU16::new(1).unwrap(), &event(), OutboxLimits::new(2)?)
            .await,
        Err(LeasedExpiryError::Unavailable)
    );
    let job: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT state, lease_token, transition_version FROM scheduler_jobs WHERE job_id = 'job-started'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(job, ("leased".into(), Some("token-started".into()), 0));
    let counters: (i64, i32, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, p.unstarted, c.pending_count \
         FROM scheduler_partitions p CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (3, 2, 1, 3));
    Ok(())
}
