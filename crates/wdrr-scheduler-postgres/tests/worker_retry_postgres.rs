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
    postgres::PostgresFixture,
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
async fn fixture(
    handoff_timeout: Duration,
) -> Result<(PostgresFixture, ClaimedJob), Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(100),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        handoff_timeout,
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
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
    let owner = CoordinatorId::new("owner")?;
    let key = key();
    let lease = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key, &owner, Duration::from_secs(60))
        .await?
        .unwrap();
    let RingPreparationOutcome::Candidate(head) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(
                &key,
                &owner,
                lease.fence,
                NonZeroU16::new(1).unwrap(),
                ClaimTiming::new(timing, handoff).unwrap(),
            )
            .await?
    else {
        panic!("expected candidate")
    };
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(f.pool.clone())
        .claim(
            &key,
            &owner,
            lease.fence,
            &head,
            &WorkerId::new("worker")?,
            &LeaseToken::new("token")?,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    else {
        panic!("expected claim")
    };
    Ok((f, *claim))
}
async fn snapshot(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT row_to_json(s)::text FROM (SELECT p.pending_count, p.in_flight, p.unstarted, p.provider_last_start_at, p.provider_next_slot_at, p.ring_cursor, p.ring_turn, q.deficit, q.visit_funded, q.head_sequence, q.pending_count AS queue_pending, j.state, j.lease_token, j.lease_expires_at, j.max_lease_expires_at, j.attempt_started_at, j.previous_attempts, j.transition_version, c.pending_count AS global_pending, (SELECT json_agg(r ORDER BY r.effective_user) FROM scheduler_user_rates r) AS rates, (SELECT count(*) FROM scheduler_outbox) AS events, (SELECT count(*) FROM scheduler_audit) AS audit FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_jobs j CROSS JOIN scheduler_capacity c) s").fetch_one(&f.pool).await
}
async fn inject(
    f: &PostgresFixture,
    stage: &str,
    state: &str,
    failures: u16,
) -> Result<(), sqlx::Error> {
    let event = match stage {
        "marker" => "UPDATE OF attempt_started_at ON scheduler_jobs",
        "rate" => "UPDATE OF next_allowed_at ON scheduler_user_rates",
        "release" => "UPDATE OF in_flight ON scheduler_partitions",
        "audit" => "INSERT ON scheduler_audit",
        "renew" => "UPDATE OF lease_expires_at ON scheduler_jobs",
        _ => panic!("unknown synthetic fault stage"),
    };
    assert!(["40001", "40P01", "23505"].contains(&state));
    // The nontransactional sequence counts attempted writes in this fixture
    // only. Production side effects are not part of an automatic retry loop.
    sqlx::raw_sql(&format!("CREATE SEQUENCE worker_retry_calls; CREATE FUNCTION worker_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('worker_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private database detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER worker_retry_fault BEFORE {event} FOR EACH ROW EXECUTE FUNCTION worker_retry_fault()"))
        .execute(&f.pool).await?;
    Ok(())
}
async fn calls(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM worker_retry_calls")
        .fetch_one(&f.pool)
        .await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn attempt_start_abort_retries_charge_one_marker_attempt_and_pair_of_slots()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, stage) in [("40001", "rate"), ("40P01", "marker")] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        inject(&f, stage, state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresAttemptStartRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let AttemptStartOutcome::Started(attempt) = repository.start(&claim).await? else {
            panic!("expected committed start")
        };
        assert_eq!(attempt.attempt_number().get(), 1);
        assert_eq!(attempt.claim(), &claim);
        let state: (i32, bool, i32, i32, bool, bool, bool) = sqlx::query_as("SELECT j.previous_attempts, j.attempt_started_at IS NOT NULL, p.unstarted, p.in_flight, p.provider_last_start_at >= j.attempt_started_at, p.provider_next_slot_at = p.provider_last_start_at + interval '1 microsecond', r.next_allowed_at = p.provider_last_start_at + interval '1 microsecond' FROM scheduler_jobs j CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_user_rates r").fetch_one(&f.pool).await?;
        assert_eq!(state, (1, true, 0, 1, true, true, true));
        let before = snapshot(&f).await?;
        assert_eq!(
            repository.start(&claim).await?,
            AttemptStartOutcome::AlreadyStarted
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn attempt_start_exhaustion_nonretryable_and_legacy_leave_unstarted_state_untouched()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        let before = snapshot(&f).await?;
        inject(&f, "rate", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresAttemptStartRepository::new(f.pool.clone())
        } else {
            PostgresAttemptStartRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository.start(&claim).await,
            Err(AttemptStartError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn attempt_start_backoff_rechecks_gates_and_drop_leaves_no_marker_or_slot_charge()
-> Result<(), Box<dyn std::error::Error>> {
    for gate in ["drop", "held", "paused", "handoff", "provider", "cancelled"] {
        let (f, claim) =
            fixture(Duration::from_secs(if gate == "handoff" { 2 } else { 20 })).await?;
        inject(&f, "rate", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresAttemptStartRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut start = repository.start(&claim);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut start => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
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
            "provider" => {
                sqlx::query("UPDATE scheduler_partitions SET provider_next_slot_at = clock_timestamp() + interval '1 hour'").execute(&f.pool).await?;
            }
            "cancelled" => {
                let command = CancellationCommand {
                    job_id: claim.job.id.clone(),
                    actor: ActorId::new("operator")?,
                    reason: ErrorCode::new("requested")?,
                };
                let event = CompletionEvent {
                    event_type: EventType::new("job.cancelled")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![],
                };
                PostgresCancellationRepository::new(f.pool.clone())
                    .cancel(&command, &event, OutboxLimits::new(1024)?)
                    .await?;
            }
            "drop" | "handoff" => {}
            _ => unreachable!(),
        }
        let before = snapshot(&f).await?;
        if gate == "drop" {
            drop(start);
        } else {
            let result = tokio::time::timeout(Duration::from_secs(5), start).await??;
            let expected = match gate {
                "held" => AttemptStartOutcome::Blocked(AttemptStartBlock::QueueHeld),
                "paused" => AttemptStartOutcome::Blocked(AttemptStartBlock::PartitionMode),
                "handoff" => AttemptStartOutcome::Blocked(AttemptStartBlock::HandoffExpired),
                "provider" => AttemptStartOutcome::Blocked(AttemptStartBlock::ProviderRate),
                "cancelled" => AttemptStartOutcome::StaleLease,
                _ => unreachable!(),
            };
            assert_eq!(result, expected);
        }
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 1);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn decline_retry_releases_and_refunds_once_with_one_truncation_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for truncated in [false, true] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        if truncated {
            sqlx::query("UPDATE scheduler_partitions SET base_quantum = 1, max_job_cost = 1, max_deficit = 1").execute(&f.pool).await?;
        }
        inject(
            &f,
            if truncated { "audit" } else { "release" },
            if truncated { "40P01" } else { "40001" },
            1,
        )
        .await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresDeclineRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        assert_eq!(
            repository.decline(&claim).await?,
            DeclineOutcome::Declined {
                truncated_credit: u64::from(truncated)
            }
        );
        let state: (String, bool, i32, i32, i64, i64, i32) = sqlx::query_as("SELECT j.state, j.lease_token IS NULL, p.in_flight, p.unstarted, q.deficit, j.transition_version, j.previous_attempts FROM scheduler_jobs j CROSS JOIN scheduler_partitions p CROSS JOIN scheduler_user_queues q").fetch_one(&f.pool).await?;
        assert_eq!(
            state,
            (
                "pending".into(),
                true,
                0,
                0,
                if truncated { 1 } else { 2 },
                2,
                0
            )
        );
        let audits: Vec<String> = sqlx::query_scalar(
            "SELECT reason FROM scheduler_audit WHERE action = 'unstarted_decline'",
        )
        .fetch_all(&f.pool)
        .await?;
        assert_eq!(
            audits,
            vec![format!("truncated_credit={}", u8::from(truncated))]
        );
        let before = snapshot(&f).await?;
        assert_eq!(
            repository.decline(&claim).await?,
            DeclineOutcome::StaleLease
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn decline_exhaustion_nonretryable_and_legacy_roll_back_refund_release_and_audit()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        let before = snapshot(&f).await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresDeclineRepository::new(f.pool.clone())
        } else {
            PostgresDeclineRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository.decline(&claim).await,
            Err(DeclineError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn decline_rechecks_started_cancelled_and_released_work_after_backoff()
-> Result<(), Box<dyn std::error::Error>> {
    for race in ["drop", "start", "cancel", "release"] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresDeclineRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut decline = repository.decline(&claim);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut decline => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        match race {
            "start" => {
                assert!(matches!(
                    PostgresAttemptStartRepository::new(f.pool.clone())
                        .start(&claim)
                        .await?,
                    AttemptStartOutcome::Started(_)
                ));
            }
            "cancel" => {
                let command = CancellationCommand {
                    job_id: claim.job.id.clone(),
                    actor: ActorId::new("operator")?,
                    reason: ErrorCode::new("requested")?,
                };
                let event = CompletionEvent {
                    event_type: EventType::new("job.cancelled")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![],
                };
                PostgresCancellationRepository::new(f.pool.clone())
                    .cancel(&command, &event, OutboxLimits::new(1024)?)
                    .await?;
            }
            "release" => {
                assert!(matches!(
                    PostgresDeclineRepository::new(f.pool.clone())
                        .decline(&claim)
                        .await?,
                    DeclineOutcome::Declined { .. }
                ));
            }
            "drop" => {}
            _ => unreachable!(),
        }
        let before = snapshot(&f).await?;
        if race == "drop" {
            drop(decline);
        } else {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), decline).await??,
                if race == "start" {
                    DeclineOutcome::AlreadyStarted
                } else {
                    DeclineOutcome::StaleLease
                }
            );
        }
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

async fn started(
    f: &PostgresFixture,
    claim: &ClaimedJob,
) -> Result<StartedAttempt, Box<dyn std::error::Error>> {
    let AttemptStartOutcome::Started(attempt) = PostgresAttemptStartRepository::new(f.pool.clone())
        .start(claim)
        .await?
    else {
        panic!("expected started attempt")
    };
    Ok(*attempt)
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn renewal_retry_commits_only_within_stored_lifetime_without_recharging_rates()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        let attempt = started(&f, &claim).await?;
        let before = snapshot(&f).await?;
        inject(&f, "renew", state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresLeaseRenewalRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let LeaseRenewalOutcome::Renewed { expires_at } =
            repository.renew(&attempt, Duration::from_secs(120)).await?
        else {
            panic!("expected renewal")
        };
        assert!(expires_at > claim.lease_expires_at);
        let bounded: bool = sqlx::query_scalar("SELECT lease_expires_at = max_lease_expires_at AND lease_expires_at <= expires_at FROM scheduler_jobs").fetch_one(&f.pool).await?;
        assert!(bounded);
        let after = snapshot(&f).await?;
        let otherwise_unchanged: bool = sqlx::query_scalar(
            "SELECT ($1::jsonb - 'lease_expires_at') = ($2::jsonb - 'lease_expires_at')",
        )
        .bind(&before)
        .bind(&after)
        .fetch_one(&f.pool)
        .await?;
        assert!(otherwise_unchanged);
        assert_eq!(
            repository.renew(&attempt, Duration::from_secs(120)).await?,
            LeaseRenewalOutcome::Unchanged { expires_at }
        );
        assert_eq!(snapshot(&f).await?, after);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn renewal_exhaustion_nonretryable_and_legacy_preserve_original_expiry_and_authority()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        let attempt = started(&f, &claim).await?;
        let before = snapshot(&f).await?;
        inject(&f, "renew", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresLeaseRenewalRepository::new(f.pool.clone())
        } else {
            PostgresLeaseRenewalRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository.renew(&attempt, Duration::from_secs(120)).await,
            Err(LeaseRenewalError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn renewal_drop_completion_and_expiry_during_backoff_cannot_extend_old_work()
-> Result<(), Box<dyn std::error::Error>> {
    for race in ["drop", "complete", "expiry"] {
        let (f, claim) = fixture(Duration::from_secs(20)).await?;
        let attempt = started(&f, &claim).await?;
        inject(&f, "renew", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresLeaseRenewalRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut renew = repository.renew(&attempt, Duration::from_secs(120));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut renew => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        match race {
            "complete" => {
                let event = CompletionEvent {
                    event_type: EventType::new("job.succeeded")?,
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![],
                };
                assert!(matches!(
                    PostgresSuccessCompletionRepository::new(f.pool.clone())
                        .complete_success(&attempt, &event, OutboxLimits::new(1024)?)
                        .await?,
                    SuccessCompletionOutcome::Completed { .. }
                ));
            }
            "expiry" => {
                sqlx::query("UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second', handoff_expires_at = clock_timestamp() - interval '2 seconds'").execute(&f.pool).await?;
            }
            "drop" => {}
            _ => unreachable!(),
        }
        let before = snapshot(&f).await?;
        if race == "drop" {
            drop(renew);
        } else {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), renew).await??,
                LeaseRenewalOutcome::StaleLease
            );
        }
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn unchanged_renewal_releases_the_job_before_returning()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, claim) = fixture(Duration::from_secs(20)).await?;
    let attempt = started(&f, &claim).await?;
    let (pool, cleanup) = support::release::gated_pool(&f).await?;
    let result = PostgresLeaseRenewalRepository::new(pool.clone())
        .renew(&attempt, Duration::from_micros(1))
        .await;
    let lock = sqlx::query("SELECT 1 FROM scheduler_jobs FOR UPDATE NOWAIT")
        .fetch_one(&f.pool)
        .await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(
        result?,
        LeaseRenewalOutcome::Unchanged {
            expires_at: claim.lease_expires_at
        }
    );
    lock?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn late_renewal_skips_the_lock_on_a_retry() -> Result<(), Box<dyn std::error::Error>> {
    let (f, claim) = fixture(Duration::from_secs(20)).await?;
    let attempt = started(&f, &claim).await?;
    assert_eq!(
        PostgresRetryRepository::new(f.pool.clone())
            .schedule_retry(&attempt, RetryPolicy::new(2)?, Duration::from_secs(1))
            .await?,
        RetryOutcome::Scheduled,
    );
    let mut blocker = f.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_jobs WHERE state='retry_wait' FOR UPDATE")
        .fetch_one(&mut *blocker)
        .await?;
    let renew = PostgresLeaseRenewalRepository::new(f.pool.clone());
    tokio::select! {
        result = renew.renew(&attempt, Duration::from_secs(30)) => {
            assert_eq!(result?, LeaseRenewalOutcome::StaleLease);
        }
        waiter = support::postgres::wait_for_lock_waiter(&mut blocker) => {
            waiter?;
            panic!("stale renewal waited on an unleased job");
        }
    }
    blocker.rollback().await?;
    Ok(())
}
