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
use wdrr_scheduler_postgres::*;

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
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
async fn fixture() -> Result<PostgresFixture, Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 2, 1, 2, 2, 16, 10, 10, 1, 2, 1)").execute(&f.pool).await?;
    let job = NewJob {
        id: JobId::new("job")?,
        partition: key(),
        effective_user: EffectiveUserId::new("user")?,
        original_user: None,
        application_reference: ApplicationReferenceId::new("request")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&job)
            .await?,
        AdmissionOutcome::Accepted
    );
    Ok(f)
}
async fn inject(
    f: &PostgresFixture,
    columns: &str,
    state: &str,
    failures: u16,
) -> Result<(), sqlx::Error> {
    assert!(
        [
            "coordinator_owner, coordinator_fence, coordinator_expires_at",
            "ring_cursor",
            "in_flight"
        ]
        .contains(&columns)
    );
    assert!(["40001", "40P01", "23505"].contains(&state));
    // Fixed synthetic fixture arguments only. The sequence deliberately counts
    // attempts outside transaction rollback; no production side effect uses it.
    sqlx::raw_sql(&format!("CREATE SEQUENCE dispatch_retry_calls; CREATE FUNCTION dispatch_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('dispatch_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER dispatch_retry_fault BEFORE UPDATE OF {columns} ON scheduler_partitions FOR EACH ROW EXECUTE FUNCTION dispatch_retry_fault()"))
        .execute(&f.pool).await?;
    Ok(())
}
async fn calls(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM dispatch_retry_calls")
        .fetch_one(&f.pool)
        .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn coordinator_abort_retries_mint_one_fence_and_renew_without_minting()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let f = fixture().await?;
        inject(
            &f,
            "coordinator_owner, coordinator_fence, coordinator_expires_at",
            state,
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresCoordinatorRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let key = key();
        let owner = CoordinatorId::new("owner")?;
        let lease = repository
            .acquire(&key, &owner, Duration::from_secs(30))
            .await?
            .unwrap();
        assert_eq!(lease.fence.get(), 1);
        assert_eq!(calls(&f).await?, 2);
        sqlx::query("ALTER SEQUENCE dispatch_retry_calls RESTART WITH 1")
            .execute(&f.pool)
            .await?;
        let renewed = repository
            .renew(&key, &owner, lease.fence, Duration::from_secs(30))
            .await?
            .unwrap();
        assert_eq!(renewed.fence, lease.fence);
        assert!(renewed.expires_at >= lease.expires_at);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 2);
        let current: (i64, String, i64, i32, i32) = sqlx::query_as("SELECT coordinator_fence, coordinator_owner, pending_count, in_flight, unstarted FROM scheduler_partitions").fetch_one(&f.pool).await?;
        assert_eq!(current, (1, "owner".into(), 1, 0, 0));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn coordinator_exhaustion_nonretryable_and_legacy_leave_fence_unminted()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let f = fixture().await?;
        inject(
            &f,
            "coordinator_owner, coordinator_fence, coordinator_expires_at",
            state,
            10,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresCoordinatorRepository::new(f.pool.clone())
        } else {
            PostgresCoordinatorRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository
                .acquire(
                    &key(),
                    &CoordinatorId::new("owner")?,
                    Duration::from_secs(30)
                )
                .await,
            Err(CoordinatorError::Unavailable)
        );
        let current: (i64, Option<String>, bool) = sqlx::query_as("SELECT coordinator_fence, coordinator_owner, coordinator_expires_at IS NULL FROM scheduler_partitions").fetch_one(&f.pool).await?;
        assert_eq!(current, (0, None, true));
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn coordinator_renewal_rechecks_takeover_after_aborted_write()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let key = key();
    let owner = CoordinatorId::new("owner")?;
    let successor = CoordinatorId::new("successor")?;
    let original = PostgresCoordinatorRepository::new(f.pool.clone());
    let lease = original
        .acquire(&key, &owner, Duration::from_secs(30))
        .await?
        .unwrap();
    inject(
        &f,
        "coordinator_owner, coordinator_fence, coordinator_expires_at",
        "40P01",
        1,
    )
    .await?;
    let samples = Arc::new(Samples::default());
    let repository = PostgresCoordinatorRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 3, Duration::from_secs(3)),
    );
    let (result, new_lease) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(repository.renew(&key, &owner, lease.fence, Duration::from_secs(30)), async {
            samples.sampled.notified().await;
            sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() - interval '1 second'").execute(&f.pool).await.unwrap();
            original.acquire(&key, &successor, Duration::from_secs(30)).await.unwrap().unwrap()
        })
    }).await?;
    assert_eq!(result?, None);
    assert_eq!(new_lease.fence.get(), 2);
    let current: (i64, String) =
        sqlx::query_as("SELECT coordinator_fence, coordinator_owner FROM scheduler_partitions")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(current, (2, "successor".into()));
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

async fn scheduling_snapshot(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT row_to_json(s)::text FROM (SELECT p.ring_cursor, p.ring_turn, p.in_flight, p.unstarted, p.pending_count, p.provider_next_slot_at, q.deficit, q.visit_funded, q.head_sequence, q.pending_count AS queue_pending, j.state, j.lease_token, j.previous_attempts FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs j) s")
        .fetch_one(&f.pool).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn preparation_retry_counts_only_committed_bounded_visits()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let f = fixture().await?;
        let key = key();
        let owner = CoordinatorId::new("owner")?;
        let lease = PostgresCoordinatorRepository::new(f.pool.clone())
            .acquire(&key, &owner, Duration::from_secs(30))
            .await?
            .unwrap();
        sqlx::raw_sql(
            "UPDATE scheduler_partitions SET base_quantum = 1; UPDATE scheduler_jobs SET cost = 2",
        )
        .execute(&f.pool)
        .await?;
        inject(&f, "ring_cursor", state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresRingPreparationRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let one = NonZeroU16::new(1).unwrap();
        assert_eq!(
            repository.prepare(&key, &owner, lease.fence, one).await?,
            RingPreparationOutcome::Continue
        );
        let visit: (i64, bool, i64) = sqlx::query_as("SELECT q.deficit, q.visit_funded, p.ring_turn FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p").fetch_one(&f.pool).await?;
        assert_eq!(visit, (1, false, 1));
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let outcome = repository.prepare(&key, &owner, lease.fence, one).await?;
        assert!(
            matches!(outcome, RingPreparationOutcome::Candidate(ref head) if head.job_id.as_str() == "job")
        );
        let funded = scheduling_snapshot(&f).await?;
        assert_eq!(
            repository.prepare(&key, &owner, lease.fence, one).await?,
            outcome
        );
        assert_eq!(scheduling_snapshot(&f).await?, funded);
        let visit: (i64, bool, i64) = sqlx::query_as("SELECT q.deficit, q.visit_funded, p.ring_turn FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p").fetch_one(&f.pool).await?;
        assert_eq!(visit, (2, true, 1));
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn preparation_exhaustion_nonretryable_and_legacy_roll_back_credit_and_cursor()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let f = fixture().await?;
        let key = key();
        let owner = CoordinatorId::new("owner")?;
        let lease = PostgresCoordinatorRepository::new(f.pool.clone())
            .acquire(&key, &owner, Duration::from_secs(30))
            .await?
            .unwrap();
        let before = scheduling_snapshot(&f).await?;
        inject(&f, "ring_cursor", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresRingPreparationRepository::new(f.pool.clone())
        } else {
            PostgresRingPreparationRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository
                .prepare(&key, &owner, lease.fence, NonZeroU16::new(1).unwrap())
                .await,
            Err(RingPreparationError::Unavailable)
        );
        assert_eq!(scheduling_snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn preparation_drop_and_takeover_during_backoff_preserve_original_scheduling_state()
-> Result<(), Box<dyn std::error::Error>> {
    for drop_during_backoff in [true, false] {
        let f = fixture().await?;
        let key = key();
        let owner = CoordinatorId::new("owner")?;
        let coordinator = PostgresCoordinatorRepository::new(f.pool.clone());
        let lease = coordinator
            .acquire(&key, &owner, Duration::from_secs(30))
            .await?
            .unwrap();
        let before = scheduling_snapshot(&f).await?;
        inject(&f, "ring_cursor", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresRingPreparationRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut prepare =
            repository.prepare(&key, &owner, lease.fence, NonZeroU16::new(1).unwrap());
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut prepare => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        if drop_during_backoff {
            drop(prepare);
        } else {
            sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() - interval '1 second'").execute(&f.pool).await?;
            let new_lease = coordinator
                .acquire(
                    &key,
                    &CoordinatorId::new("successor")?,
                    Duration::from_secs(30),
                )
                .await?
                .unwrap();
            assert_eq!(new_lease.fence.get(), 2);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), prepare).await??,
                RingPreparationOutcome::StaleCoordinator
            );
        }
        assert_eq!(scheduling_snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 1);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
