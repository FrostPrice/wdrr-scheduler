#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;

use std::{num::NonZeroU16, time::Duration};

use postgres::PostgresFixture;
use tokio::sync::watch;
use wdrr_scheduler_core::{CompletionEvent, EventType, OutboxLimits, RetryPolicy};
use wdrr_scheduler_postgres::{
    PostgresExhaustedLeaseRecoveryRepository, PostgresExpiryRepository,
    PostgresHandoffRecoveryRepository, PostgresInsufficientWindowRecoveryRepository,
    PostgresLeasedCancellationRecoveryRepository, PostgresLeasedExpiryRepository,
    PostgresStartedLeaseRecoveryRepository, migrate_postgres,
};
use wdrr_scheduler_runtime::{
    RecoveryInputs, RecoveryRunError, RecoveryRunSettings, RecoveryRunner,
};

fn event(kind: &str) -> CompletionEvent {
    CompletionEvent {
        event_type: EventType::new(kind).unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1],
    }
}

#[test]
fn settings_reject_zero_poll_delays() {
    let one = Duration::from_millis(1);
    let limit = NonZeroU16::new(1).unwrap();
    assert_eq!(
        RecoveryRunSettings::new(limit, Duration::ZERO, one, one, one),
        Err(RecoveryRunError::InvalidTiming)
    );
    assert_eq!(
        RecoveryRunSettings::new(limit, one, one, Duration::ZERO, one),
        Err(RecoveryRunError::InvalidTiming)
    );
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn runner_recovers_handoff_and_terminalizes_due_jobs()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 3)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight, unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 2, 1, 3, 2, 1)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, next_sequence, head_sequence, weight, pending_count, deficit) VALUES ('sample', 'tenant', 'provider', 'expired-user', 2, 1, 1, 1, 0), ('sample', 'tenant', 'provider', 'handoff-user', 2, 1, 1, 1, 0), ('sample', 'tenant', 'provider', 'window-user', 2, 1, 1, 1, 0)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, expires_at) VALUES ('expired-job', 'sample', 'tenant', 'provider', 'expired-user', 1, 'expired-request', 1, 'inline', 1, ''::bytea, clock_timestamp() - interval '1 hour')")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, handoff_expires_at) VALUES ('handoff-job', 'sample', 'tenant', 'provider', 'handoff-user', 1, 'handoff-request', 1, 'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', 'worker', 'token', clock_timestamp() - interval '2 minutes', clock_timestamp() - interval '1 minute', clock_timestamp() - interval '90 seconds')")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, handoff_expires_at, attempt_started_at, previous_attempts) VALUES ('window-job', 'sample', 'tenant', 'provider', 'window-user', 1, 'window-request', 1, 'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '10 seconds', 'worker', 'window-token', clock_timestamp() - interval '2 minutes', clock_timestamp() - interval '1 minute', clock_timestamp() - interval '90 seconds', clock_timestamp() - interval '80 seconds', 1)")
        .execute(&fixture.pool)
        .await?;

    let cancellation = PostgresLeasedCancellationRecoveryRepository::new(fixture.pool.clone());
    let leased_expiry = PostgresLeasedExpiryRepository::new(fixture.pool.clone());
    let handoff = PostgresHandoffRecoveryRepository::new(fixture.pool.clone());
    let unleased_expiry = PostgresExpiryRepository::new(fixture.pool.clone());
    let exhausted = PostgresExhaustedLeaseRecoveryRepository::new(fixture.pool.clone());
    let insufficient_window =
        PostgresInsufficientWindowRecoveryRepository::new(fixture.pool.clone());
    let started = PostgresStartedLeaseRecoveryRepository::new(fixture.pool.clone());
    let cancellation_event = event("job.cancelled");
    let leased_expiry_event = event("job.expired");
    let unleased_expiry_event = event("job.expired");
    let exhausted_event = event("job.failed");
    let insufficient_window_event = event("job.failed");
    let runner = RecoveryRunner {
        cancellation: &cancellation,
        leased_expiry: &leased_expiry,
        handoff: &handoff,
        unleased_expiry: &unleased_expiry,
        exhausted: &exhausted,
        insufficient_window: &insufficient_window,
        started: &started,
        inputs: RecoveryInputs {
            cancellation_event: &cancellation_event,
            leased_expiry_event: &leased_expiry_event,
            unleased_expiry_event: &unleased_expiry_event,
            exhausted_event: &exhausted_event,
            insufficient_window_event: &insufficient_window_event,
            outbox_limits: OutboxLimits::new(10)?,
            retry_policy: RetryPolicy::new(2)?,
            started_retry_delay: Duration::from_secs(30),
        },
        settings: RecoveryRunSettings::new(
            NonZeroU16::new(1).unwrap(),
            Duration::from_secs(2),
            Duration::from_millis(1),
            Duration::from_millis(10),
            Duration::from_millis(10),
        )?,
    };
    let (stop_tx, mut stop_rx) = watch::channel(false);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(runner.run(&mut stop_rx), async {
            loop {
                let states: Vec<(String, String)> =
                    sqlx::query_as("SELECT job_id, state FROM scheduler_jobs ORDER BY job_id")
                        .fetch_all(&fixture.pool)
                        .await
                        .unwrap();
                if states
                    == [
                        ("expired-job".into(), "expired".into()),
                        ("handoff-job".into(), "pending".into()),
                        ("window-job".into(), "failed".into()),
                    ]
                {
                    stop_tx.send(true).unwrap();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .0
    })
    .await??;
    let counters: (i64, i32, i32) =
        sqlx::query_as("SELECT pending_count, in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(counters, (1, 0, 0));
    let events: (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE event_type = 'job.failed') FROM scheduler_outbox",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(events, (2, 1));
    assert_eq!(runner.recover_once().await?, 0);
    Ok(())
}
