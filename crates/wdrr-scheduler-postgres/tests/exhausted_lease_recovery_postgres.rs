mod support {
    pub mod postgres;
}

use std::num::NonZeroU16;

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{
    EventType, ExhaustedLeaseEvent, ExhaustedLeaseRecoveryError, ExhaustedLeaseRecoveryRepository,
    OutboxLimits, RetryPolicy,
};
use wdrr_scheduler_postgres::{PostgresExhaustedLeaseRecoveryRepository, migrate_postgres};

async fn seed(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("INSERT INTO scheduler_capacity (max_pending, pending_count) VALUES (10, 2)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, \
         user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, \
         max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, \
         provider_start_interval_us, max_in_flight, max_unstarted, pending_count, in_flight) \
         VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, \
         16, 10, 10, 1, 2, 2, 2, 1)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user, \
         next_sequence, head_sequence, weight, pending_count, deficit, visit_funded) \
         VALUES ('sample', 'tenant', 'provider', 'user', 3, 1, 1, 2, 1, true)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at, lease_owner, lease_token, claimed_at, lease_expires_at, \
         handoff_expires_at, attempt_started_at, previous_attempts) \
         VALUES ('job-1', 'sample', 'tenant', 'provider', 'user', 1, 'request-1', 1, \
         'inline', 1, ''::bytea, 'leased', clock_timestamp() + interval '1 hour', \
         'worker', 'token-1', clock_timestamp() - interval '3 minutes', \
         clock_timestamp() - interval '1 minute', clock_timestamp() - interval '2 minutes', \
         clock_timestamp() - interval '2 minutes', 2)",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user, \
         user_sequence, application_reference, cost, payload_kind, payload_version, payload_bytes, \
         state, expires_at) VALUES ('job-2', 'sample', 'tenant', 'provider', 'user', 2, \
         'request-2', 1, 'inline', 1, ''::bytea, 'pending', clock_timestamp() + interval '1 hour')",
    )
    .execute(&fixture.pool)
    .await?;
    Ok(())
}

fn event() -> ExhaustedLeaseEvent {
    ExhaustedLeaseEvent {
        event_type: EventType::new("job.failed").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![7, 8],
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exhausted_lease_fails_once_with_fifo_counters_and_outbox()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExhaustedLeaseRecoveryRepository::new(fixture.pool.clone());
    let limits = OutboxLimits::new(2)?;
    let policy = RetryPolicy::new(2)?;
    let event = event();
    let (a, b) = tokio::join!(
        repository.fail_exhausted(NonZeroU16::new(1).unwrap(), policy, &event, limits),
        repository.fail_exhausted(NonZeroU16::new(1).unwrap(), policy, &event, limits),
    );
    let a = a?;
    let b = b?;
    assert_eq!(a.failed.len() + b.failed.len(), 1);
    let result = a.failed.first().or_else(|| b.failed.first()).unwrap();
    assert_eq!(result.job_id.as_str(), "job-1");
    assert_eq!(result.transition_version.get(), 1);
    let job: (String, Option<String>, i32, i64) = sqlx::query_as(
        "SELECT state, lease_token, previous_attempts, transition_version \
         FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("failed".into(), None, 2, 1));
    let queue: (i64, Option<i64>) = sqlx::query_as(
        "SELECT pending_count, head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (1, Some(2)));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, 0, 1));
    let outbox: (String, i64, String, Vec<u8>) = sqlx::query_as(
        "SELECT delivery_id, transition_version, event_type, body FROM scheduler_outbox",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        outbox,
        (
            result.delivery_id.as_str().into(),
            1,
            "job.failed".into(),
            vec![7, 8]
        )
    );
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'exhausted_lease_failed'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn outbox_failure_rolls_back_terminal_recovery() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    seed(&fixture).await?;
    let repository = PostgresExhaustedLeaseRecoveryRepository::new(fixture.pool.clone());
    let policy = RetryPolicy::new(2)?;
    assert_eq!(
        repository
            .fail_exhausted(
                NonZeroU16::new(1).unwrap(),
                policy,
                &event(),
                OutboxLimits::new(1)?,
            )
            .await,
        Err(ExhaustedLeaseRecoveryError::BodyTooLarge)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION reject_recovery_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'synthetic outbox failure'; END $$; \
         CREATE TRIGGER reject_recovery_outbox BEFORE INSERT ON scheduler_outbox \
         FOR EACH ROW EXECUTE FUNCTION reject_recovery_outbox();",
    )
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        repository
            .fail_exhausted(
                NonZeroU16::new(1).unwrap(),
                policy,
                &event(),
                OutboxLimits::new(2)?,
            )
            .await,
        Err(ExhaustedLeaseRecoveryError::Unavailable)
    );
    let job: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT state, lease_token, transition_version FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("leased".into(), Some("token-1".into()), 0));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (2, 1, 2));
    Ok(())
}
