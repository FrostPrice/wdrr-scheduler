mod support {
    pub mod postgres;
}

use std::{num::NonZeroU16, time::Duration};

use support::postgres::PostgresFixture;
use wdrr_scheduler_core::{RetryPolicy, StartedLeaseRecoveryRepository};
use wdrr_scheduler_postgres::{PostgresStartedLeaseRecoveryRepository, migrate_postgres};

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn expired_started_lease_retries_once_and_preserves_fifo_and_pending_counts()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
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
         next_sequence, head_sequence, weight, pending_count) \
         VALUES ('sample', 'tenant', 'provider', 'user', 3, 1, 1, 2)",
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
         clock_timestamp() - interval '2 minutes', 1)",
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
    let reaper = PostgresStartedLeaseRecoveryRepository::new(fixture.pool.clone());
    let policy = RetryPolicy::new(2)?;
    let (first, second) = tokio::join!(
        reaper.recover_expired(NonZeroU16::new(1).unwrap(), policy, Duration::from_secs(30)),
        reaper.recover_expired(NonZeroU16::new(1).unwrap(), policy, Duration::from_secs(30)),
    );
    assert_eq!(first?.retried.len() + second?.retried.len(), 1);
    let job: (String, Option<String>, i32, i64, bool) = sqlx::query_as(
        "SELECT state, lease_token, previous_attempts, transition_version, \
         ready_at > clock_timestamp() FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(job, ("retry_wait".into(), None, 1, 1, true));
    let queue: (Option<i64>, i64) = sqlx::query_as(
        "SELECT head_sequence, pending_count FROM scheduler_user_queues WHERE effective_user = 'user'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(queue, (Some(1), 2));
    let counters: (i64, i32, i64) = sqlx::query_as(
        "SELECT p.pending_count, p.in_flight, c.pending_count FROM scheduler_partitions p \
         CROSS JOIN scheduler_capacity c",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (2, 0, 2));
    let audit: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM scheduler_audit WHERE action = 'started_lease_retry'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(audit, 1);
    // An exhausted attempt stays leased for a separate terminal recovery path.
    sqlx::query(
        "UPDATE scheduler_jobs SET state = 'leased', lease_owner = 'worker', \
         lease_token = 'token-2', claimed_at = clock_timestamp() - interval '3 minutes', \
         lease_expires_at = clock_timestamp() - interval '1 minute', \
         handoff_expires_at = clock_timestamp() - interval '2 minutes', \
         attempt_started_at = clock_timestamp() - interval '2 minutes', previous_attempts = 2 \
         WHERE job_id = 'job-1'",
    )
    .execute(&fixture.pool)
    .await?;
    sqlx::query("UPDATE scheduler_partitions SET in_flight = 1")
        .execute(&fixture.pool)
        .await?;
    assert!(
        reaper
            .recover_expired(NonZeroU16::new(1).unwrap(), policy, Duration::from_secs(30),)
            .await?
            .retried
            .is_empty()
    );
    let exhausted: (String, Option<String>, i32) = sqlx::query_as(
        "SELECT state, lease_token, previous_attempts FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(exhausted, ("leased".into(), Some("token-2".into()), 2));
    Ok(())
}
