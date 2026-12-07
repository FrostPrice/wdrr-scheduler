mod support {
    pub mod postgres;
}

use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use support::postgres::PostgresFixture;
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, TransactionRetryJitter, TransactionRetryPolicy, migrate_postgres,
};

#[derive(Default)]
struct Samples {
    calls: AtomicUsize,
    sampled: tokio::sync::Notify,
}
impl TransactionRetryJitter for Samples {
    fn next_jitter(&self) -> u64 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.sampled.notify_one();
        u64::MAX
    }
}
fn policy(samples: Arc<Samples>, attempts: u16, delay: Duration) -> TransactionRetryPolicy {
    TransactionRetryPolicy {
        max_attempts: NonZeroU16::new(attempts).unwrap(),
        backoff: RetryBackoff::new(delay, delay).unwrap(),
        jitter: samples,
    }
}
fn job(id: &str) -> NewJob {
    NewJob {
        id: JobId::new(id).unwrap(),
        partition: PartitionKey::new(
            NamespaceId::new("sample").unwrap(),
            TenantId::new("tenant").unwrap(),
            ProviderId::new("provider").unwrap(),
        ),
        effective_user: EffectiveUserId::new("user").unwrap(),
        original_user: None,
        application_reference: ApplicationReferenceId::new("request").unwrap(),
        cost: JobCost::new(1).unwrap(),
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![1],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    }
}
async fn fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 2, 2, 16, 10, 10, 1, 2, 1)").execute(&fixture.pool).await?;
    Ok(fixture)
}
async fn inject(fixture: &PostgresFixture, state: &str, failures: u16) -> Result<(), sqlx::Error> {
    // SQLSTATEs/counts are fixed synthetic test inputs, not application strings.
    assert!(["40001", "40P01", "23505", "08006", "57014", "P0001"].contains(&state));
    sqlx::raw_sql(&format!("CREATE SEQUENCE admission_retry_calls; CREATE FUNCTION admission_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('admission_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private database detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER admission_retry_fault BEFORE INSERT ON scheduler_jobs FOR EACH ROW EXECUTE FUNCTION admission_retry_fault()"))
        .execute(&fixture.pool).await?;
    Ok(())
}
async fn assert_empty(fixture: &PostgresFixture) -> Result<(), sqlx::Error> {
    let counts: (i64, i64, i64, i64) = sqlx::query_as("SELECT c.pending_count, p.pending_count, (SELECT count(*) FROM scheduler_jobs), (SELECT count(*) FROM scheduler_user_queues) FROM scheduler_capacity c CROSS JOIN scheduler_partitions p").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (0, 0, 0, 0));
    Ok(())
}
fn assert_unavailable(result: Result<AdmissionOutcome, AdmissionError>) {
    let Err(AdmissionError::Unavailable { code }) = result else {
        panic!("expected sanitized unavailable result")
    };
    assert_eq!(code.as_str(), "postgres-unavailable");
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn known_abort_states_retry_once_and_preserve_admission_identity()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let fixture = fixture().await?;
        inject(&fixture, state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresAdmissionRepository::with_transaction_retry(
            fixture.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let input = job("retry-job");
        assert_eq!(repository.admit(&input).await?, AdmissionOutcome::Accepted);
        assert_eq!(
            repository.admit(&input).await?,
            AdmissionOutcome::AlreadyPresent
        );
        let mut changed = input.clone();
        changed.cost = JobCost::new(2)?;
        assert_eq!(
            repository.admit(&changed).await,
            Err(AdmissionError::ConflictingJobId)
        );
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let calls: i64 = sqlx::query_scalar("SELECT last_value FROM admission_retry_calls")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(calls, 2);
        let counts: (i64, i64, i64, i64, Option<i64>, i64) = sqlx::query_as("SELECT c.pending_count, p.pending_count, q.pending_count, q.next_sequence, q.head_sequence, (SELECT count(*) FROM scheduler_jobs) FROM scheduler_capacity c CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_user_queues q").fetch_one(&fixture.pool).await?;
        assert_eq!(counts, (1, 1, 1, 2, Some(1), 1));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exhausted_conflicts_and_other_states_never_leak_partial_admission()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, limit, expected_calls, expected_samples) in [
        ("40001", 3, 3, 2),
        ("40P01", 1, 1, 0),
        ("23505", 3, 1, 0),
        ("08006", 3, 1, 0),
        ("57014", 3, 1, 0),
        ("P0001", 3, 1, 0),
    ] {
        let fixture = fixture().await?;
        inject(&fixture, state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresAdmissionRepository::with_transaction_retry(
            fixture.pool.clone(),
            policy(samples.clone(), limit, Duration::from_micros(1)),
        );
        assert_unavailable(repository.admit(&job("failed-job")).await);
        assert_empty(&fixture).await?;
        let calls: i64 = sqlx::query_scalar("SELECT last_value FROM admission_retry_calls")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(calls, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    // Existing construction does not silently enable transaction retries.
    let fixture = fixture().await?;
    inject(&fixture, "40001", 1).await?;
    assert_unavailable(
        PostgresAdmissionRepository::new(fixture.pool.clone())
            .admit(&job("legacy"))
            .await,
    );
    assert_empty(&fixture).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn dropping_backoff_starts_no_later_transaction() -> Result<(), Box<dyn std::error::Error>> {
    let fixture = fixture().await?;
    inject(&fixture, "40001", 1).await?;
    let samples = Arc::new(Samples::default());
    let repository = PostgresAdmissionRepository::with_transaction_retry(
        fixture.pool.clone(),
        policy(samples.clone(), 3, Duration::from_secs(30)),
    );
    let input = job("dropped");
    let mut admission = repository.admit(&input);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! { result = &mut admission => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
    }).await?;
    drop(admission);
    assert_empty(&fixture).await?;
    let calls: i64 = sqlx::query_scalar("SELECT last_value FROM admission_retry_calls")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(calls, 1);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn policy_and_deadline_are_revalidated_after_backoff()
-> Result<(), Box<dyn std::error::Error>> {
    for paused in [true, false] {
        let fixture = fixture().await?;
        inject(&fixture, "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresAdmissionRepository::with_transaction_retry(
            fixture.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut input = job("revalidated");
        if !paused {
            input.expires_at = SystemTime::now() + Duration::from_secs(2);
        }
        let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(repository.admit(&input), async {
                samples.sampled.notified().await;
                if paused {
                    sqlx::query("UPDATE scheduler_partitions SET mode = 'paused'")
                        .execute(&fixture.pool)
                        .await
                        .unwrap();
                }
            })
        })
        .await?;
        if paused {
            assert!(
                matches!(result, Err(AdmissionError::Rejected { code }) if code.as_str() == "partition-not-active")
            );
        } else {
            assert_eq!(result, Err(AdmissionError::Expired));
        }
        assert_empty(&fixture).await?;
        let calls: i64 = sqlx::query_scalar("SELECT last_value FROM admission_retry_calls")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(calls, 1);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn engine_serialization_conflict_retries_fresh_transactions_without_duplicate_counts()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = fixture().await?;
    let serializable = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_isolation = 'serializable'")
                    .execute(&mut *connection)
                    .await?;
                sqlx::query("SET application_name = 'admission_retry_serializable'")
                    .execute(&mut *connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*fixture.pool.connect_options()).clone())
        .await?;
    let mut writer = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_capacity FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let samples = Arc::new(Samples::default());
    let repository = PostgresAdmissionRepository::with_transaction_retry(
        serializable.clone(),
        policy(samples.clone(), 5, Duration::from_micros(1)),
    );
    let left = job("serializable-left");
    let right = job("serializable-right");
    let (left, right, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(repository.admit(&left), repository.admit(&right), async {
            loop {
                let waiters: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = 'admission_retry_serializable' AND wait_event_type = 'Lock'").fetch_one(&fixture.pool).await.unwrap();
                if waiters == 2 { break; }
                tokio::task::yield_now().await;
            }
            // Both transactions already took their original serializable
            // snapshots. Releasing this row forces one stale writer to abort.
            writer.commit().await.unwrap();
        })
    }).await?;
    assert_eq!(left?, AdmissionOutcome::Accepted);
    assert_eq!(right?, AdmissionOutcome::Accepted);
    assert!(samples.calls.load(Ordering::SeqCst) >= 1);
    let counts: (i64, i64, i64, i64, Option<i64>, i64) = sqlx::query_as("SELECT c.pending_count, p.pending_count, q.pending_count, q.next_sequence, q.head_sequence, (SELECT count(*) FROM scheduler_jobs) FROM scheduler_capacity c CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_user_queues q").fetch_one(&fixture.pool).await?;
    assert_eq!(counts, (2, 2, 2, 3, Some(1), 2));
    serializable.close().await;
    Ok(())
}
