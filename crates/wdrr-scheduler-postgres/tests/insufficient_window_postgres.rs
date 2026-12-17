mod support {
    pub mod postgres;
}

use std::{num::NonZeroU16, time::Duration};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    EventType, ExhaustedLeaseRecoveryRepository, InsufficientWindowEvent,
    InsufficientWindowRecoveryError, InsufficientWindowRecoveryRepository, LeasedExpiryRepository,
    OutboxLimits, RetryPolicy, StartedLeaseRecoveryRepository,
};
use wdrr_scheduler_postgres::{
    PostgresExhaustedLeaseRecoveryRepository, PostgresInsufficientWindowRecoveryRepository,
    PostgresLeasedExpiryRepository, PostgresStartedLeaseRecoveryRepository, migrate_postgres,
};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 2)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 2, 2, 1)")
        .execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count) VALUES ('sample', 'tenant', 'provider', 'user', 3, 1, 1, 2)")
        .execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, handoff_expires_at, attempt_started_at, previous_attempts) VALUES ('job-1', 'sample', 'tenant', 'provider', 'user', 1, 'request-1', 1, 'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '10 seconds', 'worker', 'token-1', clock_timestamp() - interval '3 minutes', clock_timestamp() - interval '1 minute', clock_timestamp() - interval '2 minutes', clock_timestamp() - interval '2 minutes', 1)")
        .execute(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ('job-2', 'sample', 'tenant', 'provider', 'user', 2, 'request-2', 1, 'inline', 1, ''::bytea, clock_timestamp() + interval '1 hour')")
        .execute(&fixture.pool).await?;
    Ok(())
}

fn event() -> InsufficientWindowEvent {
    InsufficientWindowEvent {
        event_type: EventType::new("job.failed").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn insufficient_window_fails_once_and_advances_fifo_with_outbox()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let limit = NonZeroU16::new(1).unwrap();
    let policy = RetryPolicy::new(2)?;
    let delay = Duration::from_secs(30);
    let limits = OutboxLimits::new(2)?;
    let recovery = PostgresInsufficientWindowRecoveryRepository::new(fixture.pool.clone());
    let started = PostgresStartedLeaseRecoveryRepository::new(fixture.pool.clone());
    let exhausted = PostgresExhaustedLeaseRecoveryRepository::new(fixture.pool.clone());
    let leased_expiry = PostgresLeasedExpiryRepository::new(fixture.pool.clone());
    let event = event();
    assert!(
        recovery
            .fail_insufficient_window(limit, policy, Duration::from_secs(1), &event, limits)
            .await?
            .failed
            .is_empty()
    );
    assert!(
        started
            .recover_expired(limit, policy, delay)
            .await?
            .retried
            .is_empty()
    );
    assert!(
        exhausted
            .fail_exhausted(limit, policy, &event, limits)
            .await?
            .failed
            .is_empty()
    );
    assert!(
        leased_expiry
            .expire_due(limit, &event, limits)
            .await?
            .expired
            .is_empty()
    );
    let (left, right) = tokio::join!(
        recovery.fail_insufficient_window(limit, policy, delay, &event, limits),
        recovery.fail_insufficient_window(limit, policy, delay, &event, limits),
    );
    let left = left?;
    let right = right?;
    assert_eq!(left.failed.len() + right.failed.len(), 1);
    let job: (String, Option<String>, i32, i64) = sqlx::query_as("SELECT state, lease_token, previous_attempts, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'")
        .fetch_one(&fixture.pool).await?;
    assert_eq!(job, ("failed".into(), None, 1, 1));
    let queue: (i64, Option<i64>) = sqlx::query_as("SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'")
        .fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_capacity c")
        .fetch_one(&fixture.pool).await?;
    assert_eq!(counters, (1, 0, 1));
    let outbox: (i64, String, Vec<u8>) =
        sqlx::query_as("SELECT transition_version, event_type, body FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(outbox, (1, "job.failed".into(), vec![7, 8]));
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'insufficient_retry_window_failed'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, 1);
    assert!(
        recovery
            .fail_insufficient_window(limit, policy, delay, &event, limits)
            .await?
            .failed
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn invalid_event_and_outbox_failure_leave_lease_unchanged()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let recovery = PostgresInsufficientWindowRecoveryRepository::new(fixture.pool.clone());
    let limit = NonZeroU16::new(1).unwrap();
    let policy = RetryPolicy::new(2)?;
    let delay = Duration::from_secs(30);
    let event = event();
    assert_eq!(
        recovery
            .fail_insufficient_window(limit, policy, Duration::ZERO, &event, OutboxLimits::new(2)?)
            .await,
        Err(InsufficientWindowRecoveryError::InvalidDelay)
    );
    assert_eq!(
        recovery
            .fail_insufficient_window(limit, policy, delay, &event, OutboxLimits::new(1)?)
            .await,
        Err(InsufficientWindowRecoveryError::BodyTooLarge)
    );
    sqlx::raw_sql("CREATE FUNCTION reject_window_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; CREATE TRIGGER reject_window_outbox BEFORE INSERT ON scheduler_outbox FOR EACH ROW EXECUTE FUNCTION reject_window_outbox();")
        .execute(&fixture.pool).await?;
    assert_eq!(
        recovery
            .fail_insufficient_window(limit, policy, delay, &event, OutboxLimits::new(2)?)
            .await,
        Err(InsufficientWindowRecoveryError::Unavailable)
    );
    let job: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT state, lease_token, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("leased".into(), Some("token-1".into()), 0));
    let counters: (i64, i32) =
        sqlx::query_as("SELECT pending_count, in_flight FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(counters, (2, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn maximum_retry_delay_uses_remaining_time_without_overflow()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    seed(&fixture).await?;
    let limit = NonZeroU16::MIN;
    let policy = RetryPolicy::new(2)?;
    let delay = Duration::from_micros(i64::MAX as u64);
    let started = PostgresStartedLeaseRecoveryRepository::new(fixture.pool.clone());
    let terminal = PostgresInsufficientWindowRecoveryRepository::new(fixture.pool.clone());
    assert!(
        started
            .recover_expired(limit, policy, delay)
            .await?
            .retried
            .is_empty()
    );
    let batch = terminal
        .fail_insufficient_window(limit, policy, delay, &event(), OutboxLimits::new(2)?)
        .await?;
    assert_eq!(batch.failed.len(), 1);
    assert_eq!(batch.failed[0].job_id.as_str(), "job-1");
    Ok(())
}
