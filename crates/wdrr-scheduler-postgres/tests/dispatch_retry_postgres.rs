mod support {
    pub mod postgres;
    pub mod release;
    #[allow(dead_code)] // This suite uses the shared retry policy only.
    pub mod transaction_retry;
}
use std::{
    num::NonZeroU16,
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};
use support::{
    postgres::{PostgresFixture, wait_for_lock_waiter},
    transaction_retry::{Samples, policy},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_postgres::*;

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
            "in_flight",
            "lease_token"
        ]
        .contains(&columns)
    );
    assert!(["40001", "40P01", "23505"].contains(&state));
    // Fixed synthetic fixture arguments only. The sequence deliberately counts
    // attempts outside transaction rollback; no production side effect uses it.
    let table = if columns == "lease_token" {
        "scheduler_jobs"
    } else {
        "scheduler_partitions"
    };
    sqlx::raw_sql(&format!("CREATE SEQUENCE dispatch_retry_calls; CREATE FUNCTION dispatch_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('dispatch_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER dispatch_retry_fault BEFORE UPDATE OF {columns} ON {table} FOR EACH ROW EXECUTE FUNCTION dispatch_retry_fault()"))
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
    sqlx::query_scalar("SELECT row_to_json(s)::text FROM (SELECT p.ring_cursor, p.ring_turn, p.ring_turn_end, p.in_flight, p.unstarted, p.pending_count, p.provider_next_slot_at, q.deficit, q.visit_funded, q.head_sequence, q.pending_count AS queue_pending, j.state, j.lease_token, j.previous_attempts FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs j) s")
        .fetch_one(&f.pool).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn preparation_retry_counts_only_committed_bounded_visits()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = limits();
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
            repository
                .prepare(&key, &owner, lease.fence, one, timing)
                .await?,
            RingPreparationOutcome::Continue
        );
        let visit: (i64, bool, i64) = sqlx::query_as("SELECT q.deficit, q.visit_funded, p.ring_turn FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p").fetch_one(&f.pool).await?;
        assert_eq!(visit, (1, false, 1));
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let outcome = repository
            .prepare(&key, &owner, lease.fence, one, timing)
            .await?;
        assert!(
            matches!(outcome, RingPreparationOutcome::Candidate(ref head) if head.job_id.as_str() == "job")
        );
        let funded = scheduling_snapshot(&f).await?;
        assert_eq!(
            repository
                .prepare(&key, &owner, lease.fence, one, timing)
                .await?,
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
    let timing = limits();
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
                .prepare(
                    &key,
                    &owner,
                    lease.fence,
                    NonZeroU16::new(1).unwrap(),
                    timing
                )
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
    let timing = limits();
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
        let mut prepare = repository.prepare(
            &key,
            &owner,
            lease.fence,
            NonZeroU16::new(1).unwrap(),
            timing,
        );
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

fn limits() -> ClaimTiming {
    let timing = ExecutionTiming::new(
        Duration::from_millis(100),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap();
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2).unwrap(),
        timing,
    )
    .unwrap();
    ClaimTiming::new(timing, handoff).unwrap()
}
async fn prepared(
    f: &PostgresFixture,
) -> Result<(CoordinatorId, CoordinatorLease, PreparedHead), Box<dyn std::error::Error>> {
    let timing = limits();
    let owner = CoordinatorId::new("owner")?;
    let key = key();
    let lease = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key, &owner, Duration::from_secs(30))
        .await?
        .unwrap();
    let RingPreparationOutcome::Candidate(head) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(
                &key,
                &owner,
                lease.fence,
                NonZeroU16::new(4).unwrap(),
                timing,
            )
            .await?
    else {
        panic!("expected prepared head")
    };
    Ok((owner, lease, head))
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_retry_debits_and_reserves_once_with_the_original_token()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, columns) in [("40001", "in_flight"), ("40P01", "lease_token")] {
        let f = fixture().await?;
        let (owner, lease, head) = prepared(&f).await?;
        inject(&f, columns, state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresClaimRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let timing = limits();
        let key = key();
        let worker = WorkerId::new("worker")?;
        let token = LeaseToken::new("original-token")?;
        let ClaimOutcome::Claimed(claim) = repository
            .claim(&key, &owner, lease.fence, &head, &worker, &token, timing)
            .await?
        else {
            panic!("expected claim")
        };
        assert_eq!(claim.lease_token, token);
        assert_eq!(claim.worker, worker);
        assert_eq!(claim.previous_attempts, 0);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
        let state: (i32, i32, i64, bool, i64, i32, bool, bool) = sqlx::query_as("SELECT p.in_flight, p.unstarted, q.deficit, q.visit_funded, j.transition_version, j.previous_attempts, j.attempt_started_at IS NULL, p.provider_next_slot_at IS NULL FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs j").fetch_one(&f.pool).await?;
        assert_eq!(state, (1, 1, 1, false, 1, 0, true, true));
        let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(pending, 1);
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&f.pool)
            .await?;
        assert_eq!(events, 0);
        let before = scheduling_snapshot(&f).await?;
        assert!(matches!(
            repository
                .claim(
                    &key,
                    &owner,
                    lease.fence,
                    &head,
                    &worker,
                    &LeaseToken::new("fresh-token")?,
                    timing
                )
                .await?,
            ClaimOutcome::CapacityUnavailable | ClaimOutcome::StaleCandidate
        ));
        assert_eq!(scheduling_snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_exhaustion_nonretryable_and_legacy_roll_back_lease_and_debit()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let f = fixture().await?;
        let (owner, lease, head) = prepared(&f).await?;
        let before = scheduling_snapshot(&f).await?;
        inject(&f, "in_flight", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresClaimRepository::new(f.pool.clone())
        } else {
            PostgresClaimRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        let timing = limits();
        assert_eq!(
            repository
                .claim(
                    &key(),
                    &owner,
                    lease.fence,
                    &head,
                    &WorkerId::new("worker")?,
                    &LeaseToken::new("token")?,
                    timing
                )
                .await,
            Err(ClaimError::Unavailable)
        );
        assert_eq!(scheduling_snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_drop_or_changed_gates_during_backoff_cannot_reuse_stale_authority()
-> Result<(), Box<dyn std::error::Error>> {
    for gate in ["drop", "held", "paused", "takeover"] {
        let f = fixture().await?;
        let (owner, lease, head) = prepared(&f).await?;
        inject(&f, "in_flight", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresClaimRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let timing = limits();
        let key = key();
        let worker = WorkerId::new("worker")?;
        let token = LeaseToken::new("token")?;
        let mut claim = repository.claim(&key, &owner, lease.fence, &head, &worker, &token, timing);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut claim => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        match gate {
            "held" => {
                sqlx::query("UPDATE scheduler_user_queues SET held = true")
                    .execute(&f.pool)
                    .await?;
            }
            "paused" => {
                sqlx::query("UPDATE scheduler_partitions SET mode = 'paused'")
                    .execute(&f.pool)
                    .await?;
            }
            "takeover" => {
                sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() - interval '1 second'").execute(&f.pool).await?;
                assert_eq!(
                    PostgresCoordinatorRepository::new(f.pool.clone())
                        .acquire(
                            &key,
                            &CoordinatorId::new("successor")?,
                            Duration::from_secs(30)
                        )
                        .await?
                        .unwrap()
                        .fence
                        .get(),
                    2
                );
            }
            "drop" => {}
            _ => unreachable!(),
        }
        let before = scheduling_snapshot(&f).await?;
        if gate == "drop" {
            drop(claim);
        } else {
            let outcome = tokio::time::timeout(Duration::from_secs(5), claim).await??;
            assert_eq!(
                outcome,
                match gate {
                    "held" => ClaimOutcome::StaleCandidate,
                    "paused" => ClaimOutcome::PartitionUnavailable,
                    "takeover" => ClaimOutcome::StaleCoordinator,
                    _ => unreachable!(),
                }
            );
        }
        assert_eq!(scheduling_snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 1);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn duplicate_lease_token_remains_a_nonretryable_specific_error()
-> Result<(), Box<dyn std::error::Error>> {
    let timing = limits();
    let f = fixture().await?;
    let (owner, lease, first) = prepared(&f).await?;
    let key = key();
    let worker = WorkerId::new("worker")?;
    let token = LeaseToken::new("already-used")?;
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(f.pool.clone())
        .claim(&key, &owner, lease.fence, &first, &worker, &token, timing)
        .await?
    else {
        panic!("expected claim")
    };
    assert!(matches!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&claim)
            .await?,
        AttemptStartOutcome::Started(_)
    ));
    let second = NewJob {
        id: JobId::new("second")?,
        partition: key.clone(),
        effective_user: EffectiveUserId::new("second-user")?,
        original_user: None,
        application_reference: ApplicationReferenceId::new("second-request")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(
        PostgresAdmissionRepository::new(f.pool.clone())
            .admit(&second)
            .await?,
        AdmissionOutcome::Accepted
    );
    let RingPreparationOutcome::Candidate(second) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(
                &key,
                &owner,
                lease.fence,
                NonZeroU16::new(4).unwrap(),
                timing,
            )
            .await?
    else {
        panic!("expected second head")
    };
    let samples = Arc::new(Samples::default());
    let repository = PostgresClaimRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 3, Duration::from_micros(1)),
    );
    assert_eq!(
        repository
            .claim(&key, &owner, lease.fence, &second, &worker, &token, timing)
            .await,
        Err(ClaimError::DuplicateLeaseToken)
    );
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    let state: (i32, i32, String, i64, bool) = sqlx::query_as("SELECT p.in_flight, p.unstarted, j.state, q.deficit, q.visit_funded FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) CROSS JOIN scheduler_partitions p WHERE j.job_id = 'second'").fetch_one(&f.pool).await?;
    assert_eq!(state, (1, 0, "pending".into(), 2, true));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn rate_skip_is_fenced_retries_once_and_never_debits()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let (owner, lease, head) = prepared(&f).await?;
    let timing = limits();
    let key = key();
    let worker = WorkerId::new("worker")?;
    let token = LeaseToken::new("unused")?;
    sqlx::query("INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user,start_interval_us,next_allowed_at) VALUES ('provider','sample','tenant','provider','user',1,clock_timestamp()+interval '1 hour')")
        .execute(&f.pool).await?;
    let before = scheduling_snapshot(&f).await?;
    let samples = Arc::new(Samples::default());
    let repo = PostgresClaimRepository::with_transaction_retry(
        f.pool.clone(),
        policy(samples.clone(), 3, Duration::from_micros(1)),
    );
    let old = PreparedHead {
        job_id: JobId::new("old")?,
        ..head.clone()
    };
    assert_eq!(
        repo.claim(&key, &owner, lease.fence, &old, &worker, &token, timing)
            .await?,
        ClaimOutcome::StaleCandidate
    );
    assert_eq!(scheduling_snapshot(&f).await?, before);
    sqlx::raw_sql("CREATE FUNCTION expire_skip() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
        UPDATE scheduler_partitions SET coordinator_expires_at=clock_timestamp()-interval '1 second'; RETURN NEW; END $$; \
        CREATE TRIGGER expire_skip AFTER UPDATE OF visit_funded ON scheduler_user_queues FOR EACH ROW EXECUTE FUNCTION expire_skip()")
        .execute(&f.pool).await?;
    assert_eq!(
        repo.claim(&key, &owner, lease.fence, &head, &worker, &token, timing)
            .await?,
        ClaimOutcome::StaleCoordinator
    );
    assert_eq!(scheduling_snapshot(&f).await?, before);
    sqlx::query("DROP TRIGGER expire_skip ON scheduler_user_queues")
        .execute(&f.pool)
        .await?;
    inject(&f, "ring_cursor", "40001", 1).await?;
    assert_eq!(
        repo.claim(&key, &owner, lease.fence, &head, &worker, &token, timing)
            .await?,
        ClaimOutcome::UserRateUnavailable
    );
    assert_eq!(calls(&f).await?, 2);
    assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    let state:(i64,i64,bool,i32,i32,bool,bool)=sqlx::query_as("SELECT ring_turn,deficit,visit_funded,in_flight,unstarted,lease_token IS NULL,provider_next_slot_at IS NULL FROM scheduler_partitions CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs")
        .fetch_one(&f.pool).await?;
    assert_eq!(state, (1, 2, false, 0, 0, true, true));
    Ok(())
}

#[derive(Clone, Copy)]
enum RateWait {
    Opens,
    Blocked,
    FenceExpires,
}

enum RateRow {
    Existing,
    CreatedDuringClaim,
}

async fn prepare_shared_claim(
    f: &PostgresFixture,
) -> Result<(CoordinatorId, CoordinatorLease, PreparedHead), Box<dyn std::error::Error>> {
    sqlx::query("UPDATE scheduler_partitions SET user_rate_scope = 'tenant'")
        .execute(&f.pool)
        .await?;
    prepared(f).await
}

/// Make the first rate lookup miss, then commit the peer row while the
/// claimant is waiting for the job. Leave the claim paused for the caller.
async fn insert_rate_during_claim(
    f: &PostgresFixture,
    claim: &mut ClaimFuture<'_>,
    blocked: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut blocker = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await?;
    tokio::select! {
        result = claim => panic!("claim returned before reaching the job lock: {result:?}"),
        result = wait_for_lock_waiter(&mut blocker) => result?,
    }
    sqlx::query(
        "INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, \
         start_interval_us, policy_version, next_allowed_at) \
         VALUES ('tenant', 'sample', 'tenant', '', 'user', 2, 2, \
         clock_timestamp() + CASE WHEN $1 THEN interval '1 hour' ELSE interval '0' END)",
    )
    .bind(blocked)
    .execute(&f.pool)
    .await?;
    blocker.commit().await?;
    Ok(())
}

async fn claim_with_pool_isolation(
    isolation: &str,
    blocked: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let (owner, lease, head) = prepare_shared_claim(&f).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*f.pool.connect_options()).clone())
        .await?;
    let backend: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid(), set_config('default_transaction_isolation', $1, false)",
    )
    .bind(isolation)
    .fetch_one(&pool)
    .await?;
    let repository = PostgresClaimRepository::new(pool.clone());
    let key = key();
    let worker = WorkerId::new("worker")?;
    let token = LeaseToken::new("token")?;
    let mut claim = repository.claim(&key, &owner, lease.fence, &head, &worker, &token, limits());
    insert_rate_during_claim(&f, &mut claim, blocked).await?;
    let outcome = tokio::time::timeout(Duration::from_secs(10), claim).await??;
    let session: (i32, String) =
        sqlx::query_as("SELECT pg_backend_pid(), current_setting('transaction_isolation')")
            .fetch_one(&pool)
            .await?;
    assert_eq!(session, (backend, isolation.to_owned()));
    let state: (i64, bool, i32, i32, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT deficit, visit_funded, in_flight, unstarted, claim_rate_policy_version, lease_token \
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs",
    )
    .fetch_one(&f.pool)
    .await?;
    if blocked {
        assert_eq!(outcome, ClaimOutcome::UserRateUnavailable);
        assert_eq!(state, (2, false, 0, 0, None, None));
    } else {
        assert!(matches!(outcome, ClaimOutcome::Claimed(_)), "{outcome:?}");
        assert_eq!(state, (1, false, 1, 1, Some(2), Some("token".into())));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_observes_new_blocked_slot_with_repeatable_read_default()
-> Result<(), Box<dyn std::error::Error>> {
    claim_with_pool_isolation("repeatable read", true).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_observes_new_open_policy_with_serializable_default()
-> Result<(), Box<dyn std::error::Error>> {
    claim_with_pool_isolation("serializable", false).await
}

async fn probe_claim_locks(f: &PostgresFixture) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT 1 FROM scheduler_partitions CROSS JOIN scheduler_user_rates \
         CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs FOR UPDATE NOWAIT",
    )
    .fetch_one(&f.pool)
    .await?;
    Ok(())
}

async fn claim_after_savepoint_error(
    state: &str,
    failures: u16,
    blocked: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    let (owner, lease, head) = prepare_shared_claim(&f).await?;
    let before = scheduling_snapshot(&f).await?;
    let column = if blocked { "ring_cursor" } else { "in_flight" };
    inject(&f, column, state, failures).await?;
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    let samples = Arc::new(Samples::default());
    let repository = PostgresClaimRepository::with_transaction_retry(
        pool.clone(),
        policy(samples.clone(), 2, Duration::from_millis(10)),
    );
    let key = key();
    let worker = WorkerId::new("worker")?;
    let token = LeaseToken::new("original-token")?;
    let mut claim = repository.claim(&key, &owner, lease.fence, &head, &worker, &token, limits());
    insert_rate_during_claim(&f, &mut claim, blocked).await?;

    // Stop polling at the first backoff. The first connection cannot flush
    // a rollback queued by Drop, even when the retry uses another connection.
    let retry = state != "23505";
    let during_backoff = if retry {
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut claim => panic!("returned before backoff: {result:?}"),
                _ = samples.sampled.notified() => {}
            }
        })
        .await?;
        probe_claim_locks(&f).await
    } else {
        Ok(())
    };
    let outcome = tokio::time::timeout(Duration::from_secs(10), claim).await;
    let after = probe_claim_locks(&f).await;
    cleanup.add_permits(2);
    pool.close().await;
    during_backoff?;
    after?;
    let outcome = outcome?;
    assert_eq!(samples.calls.load(Ordering::SeqCst), usize::from(retry));
    assert_eq!(calls(&f).await?, if retry { 2 } else { 1 });
    if !retry || failures == 2 {
        assert_eq!(outcome, Err(ClaimError::Unavailable));
        assert_eq!(scheduling_snapshot(&f).await?, before);
    } else if blocked {
        assert_eq!(outcome?, ClaimOutcome::UserRateUnavailable);
        let skipped: bool = sqlx::query_scalar(
            "SELECT ring_turn = 1 AND deficit = 2 AND NOT visit_funded AND in_flight = 0 \
             AND unstarted = 0 AND lease_token IS NULL FROM scheduler_partitions \
             CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs",
        )
        .fetch_one(&f.pool)
        .await?;
        assert!(skipped);
    } else {
        let ClaimOutcome::Claimed(claimed) = outcome? else {
            panic!("retry must claim the original head")
        };
        assert_eq!(claimed.job.id, head.job_id);
        assert_eq!(claimed.worker, worker);
        assert_eq!(claimed.lease_token, token);
        let reserved: bool = sqlx::query_scalar(
            "SELECT deficit = 1 AND in_flight = 1 AND unstarted = 1 AND transition_version = 1 \
             AND claim_rate_policy_version = 2 AND coordinator_fence = $1 FROM scheduler_partitions \
             CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs",
        )
        .bind(lease.fence.get() as i64)
        .fetch_one(&f.pool)
        .await?;
        assert!(reserved);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn savepoint_serialization_failure_releases_locks_before_claim_retry()
-> Result<(), Box<dyn std::error::Error>> {
    claim_after_savepoint_error("40001", 1, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn savepoint_deadlock_releases_locks_before_rate_skip_retry()
-> Result<(), Box<dyn std::error::Error>> {
    claim_after_savepoint_error("40P01", 1, true).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn savepoint_nonretryable_error_releases_claim_locks()
-> Result<(), Box<dyn std::error::Error>> {
    claim_after_savepoint_error("23505", 1, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn savepoint_retry_exhaustion_releases_claim_locks() -> Result<(), Box<dyn std::error::Error>>
{
    claim_after_savepoint_error("40001", 2, false).await
}

async fn claim_during_rate_update(
    scope: &str,
    row: RateRow,
    case: RateWait,
) -> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    sqlx::query("UPDATE scheduler_partitions SET user_rate_scope = $1")
        .bind(scope)
        .execute(&f.pool)
        .await?;
    let create_rate = || {
        sqlx::query(
            "INSERT INTO scheduler_user_rates \
             (scope, namespace, tenant, provider, effective_user, start_interval_us) \
             VALUES ($1, 'sample', $2, '', 'user', 1)",
        )
        .bind(scope)
        .bind(if scope == "tenant" { "tenant" } else { "" })
        .execute(&f.pool)
    };
    if matches!(row, RateRow::Existing) {
        create_rate().await?;
    }
    let (owner, lease, head) = prepared(&f).await?;
    let before = scheduling_snapshot(&f).await?;
    let mut blocker = f.pool.begin().await?;
    let lock_rate = "SELECT 1 FROM scheduler_user_rates FOR UPDATE";
    match row {
        RateRow::Existing => {
            sqlx::query(lock_rate).fetch_one(&mut *blocker).await?;
        }
        RateRow::CreatedDuringClaim => {
            sqlx::query("SELECT 1 FROM scheduler_jobs FOR UPDATE")
                .fetch_one(&mut *blocker)
                .await?;
        }
    }
    if matches!(case, RateWait::FenceExpires) {
        sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at = clock_timestamp() + interval '2 seconds'")
            .execute(&f.pool).await?;
    }

    let samples = Arc::new(Samples::default());
    let claims = match row {
        RateRow::Existing => PostgresClaimRepository::new(f.pool.clone()),
        RateRow::CreatedDuringClaim => PostgresClaimRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        ),
    };
    let worker = WorkerId::new("worker")?;
    let token = LeaseToken::new("waiting")?;
    let waiting = tokio::spawn(async move {
        claims
            .claim(
                &key(),
                &owner,
                lease.fence,
                &head,
                &worker,
                &token,
                limits(),
            )
            .await
    });
    wait_for_lock_waiter(&mut blocker).await?;
    let mut setter = match row {
        RateRow::Existing => blocker,
        RateRow::CreatedDuringClaim => {
            // Commit the missing row, then hold it until the claimant has
            // released both FIFO locks and returned to the rate lock.
            create_rate().await?;
            let mut setter = f.pool.begin().await?;
            sqlx::query(lock_rate).fetch_one(&mut *setter).await?;
            blocker.commit().await?;
            wait_for_lock_waiter(&mut setter).await?;
            sqlx::query(
                "SELECT 1 FROM scheduler_user_queues CROSS JOIN scheduler_jobs FOR UPDATE NOWAIT",
            )
            .fetch_one(&f.pool)
            .await?;
            assert!(
                sqlx::query("SELECT 1 FROM scheduler_partitions FOR UPDATE SKIP LOCKED")
                    .fetch_optional(&f.pool)
                    .await?
                    .is_none(),
                "the original partition fence must stay locked"
            );
            setter
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        if matches!(case, RateWait::FenceExpires) {
            while sqlx::query_scalar::<_, bool>(
                "SELECT coordinator_expires_at > clock_timestamp() FROM scheduler_partitions",
            )
            .fetch_one(&f.pool)
            .await?
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    sqlx::query(
        "UPDATE scheduler_user_rates SET start_interval_us = 2, policy_version = 2, \
         next_allowed_at = clock_timestamp() + CASE WHEN $1 THEN interval '1 hour' \
         ELSE interval '0' END",
    )
    .bind(matches!(case, RateWait::Blocked))
    .execute(&mut *setter)
    .await?;
    setter.commit().await?;

    let outcome = tokio::time::timeout(Duration::from_secs(10), waiting).await???;
    assert_eq!(samples.calls.load(Ordering::SeqCst), 0);
    match case {
        RateWait::Opens => {
            assert!(matches!(outcome, ClaimOutcome::Claimed(_)), "{outcome:?}");
            let current: bool = sqlx::query_scalar(
                "SELECT claimed_at >= next_allowed_at AND claim_rate_policy_version = 2 \
                 AND handoff_expires_at = claimed_at + interval '2 seconds' \
                 AND deficit = 1 AND in_flight = 1 AND unstarted = 1 \
                 FROM scheduler_jobs CROSS JOIN scheduler_user_rates \
                 CROSS JOIN scheduler_partitions CROSS JOIN scheduler_user_queues",
            )
            .fetch_one(&f.pool)
            .await?;
            assert!(current);
        }
        RateWait::Blocked => {
            assert_eq!(outcome, ClaimOutcome::UserRateUnavailable);
            let skipped: bool = sqlx::query_scalar(
                "SELECT ring_turn = 1 AND deficit = 2 AND NOT visit_funded \
                 AND in_flight = 0 AND unstarted = 0 AND lease_token IS NULL \
                 FROM scheduler_partitions CROSS JOIN scheduler_user_queues CROSS JOIN scheduler_jobs",
            ).fetch_one(&f.pool).await?;
            assert!(skipped);
        }
        RateWait::FenceExpires => {
            assert_eq!(outcome, ClaimOutcome::StaleCoordinator);
            assert_eq!(scheduling_snapshot(&f).await?, before);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_uses_the_slot_opened_during_a_rate_lock_wait()
-> Result<(), Box<dyn std::error::Error>> {
    claim_during_rate_update("tenant", RateRow::Existing, RateWait::Opens).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_skips_a_slot_still_blocked_after_a_rate_lock_wait()
-> Result<(), Box<dyn std::error::Error>> {
    claim_during_rate_update("namespace", RateRow::Existing, RateWait::Blocked).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_rechecks_fence_expiry_after_a_rate_lock_wait()
-> Result<(), Box<dyn std::error::Error>> {
    claim_during_rate_update("tenant", RateRow::Existing, RateWait::FenceExpires).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_relocks_new_shared_rate_before_fifo_and_uses_updated_policy()
-> Result<(), Box<dyn std::error::Error>> {
    claim_during_rate_update("namespace", RateRow::CreatedDuringClaim, RateWait::Opens).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn claim_rechecks_fence_after_relocking_new_shared_rate()
-> Result<(), Box<dyn std::error::Error>> {
    claim_during_rate_update(
        "tenant",
        RateRow::CreatedDuringClaim,
        RateWait::FenceExpires,
    )
    .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancelled_candidate_precedes_a_conflicting_shared_default()
-> Result<(), Box<dyn std::error::Error>> {
    let f = fixture().await?;
    sqlx::query("UPDATE scheduler_partitions SET user_rate_scope = 'tenant'")
        .execute(&f.pool)
        .await?;
    let (owner, lease, head) = prepared(&f).await?;
    let command = CancellationCommand {
        job_id: head.job_id.clone(),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("cancelled")?,
    };
    let event = CancellationEvent {
        event_type: EventType::new("job.cancelled")?,
        payload_version: NonZeroU16::MIN,
        body: vec![],
    };
    assert!(matches!(
        PostgresCancellationRepository::new(f.pool.clone())
            .cancel(&command, &event, OutboxLimits::new(16)?)
            .await?,
        CancellationOutcome::Cancelled { .. }
    ));
    sqlx::query(
        "INSERT INTO scheduler_user_rates \
         (scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at) \
         VALUES ('tenant','sample','tenant','','user',2,clock_timestamp()+interval '1 hour')",
    )
    .execute(&f.pool)
    .await?;
    let before = scheduling_snapshot(&f).await?;
    let repo = PostgresClaimRepository::new(f.pool.clone());
    for blocked in [true, false] {
        if !blocked {
            sqlx::query("UPDATE scheduler_user_rates SET next_allowed_at = NULL")
                .execute(&f.pool)
                .await?;
        }
        assert_eq!(
            repo.claim(
                &key(),
                &owner,
                lease.fence,
                &head,
                &WorkerId::new("worker")?,
                &LeaseToken::new("unused")?,
                limits()
            )
            .await?,
            ClaimOutcome::StaleCandidate
        );
        assert_eq!(scheduling_snapshot(&f).await?, before);
    }
    Ok(())
}
