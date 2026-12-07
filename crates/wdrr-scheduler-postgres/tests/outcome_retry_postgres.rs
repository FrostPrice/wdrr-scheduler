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
async fn fixture() -> Result<(PostgresFixture, StartedAttempt), Box<dyn std::error::Error>> {
    let f = PostgresFixture::start().await?;
    migrate_postgres(&f.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&f.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 2, 1, 2, 2, 16, 10, 10, 1, 2, 1)").execute(&f.pool).await?;
    for number in 1..=2 {
        let job = NewJob {
            id: JobId::new(format!("job-{number}"))?,
            partition: key(),
            effective_user: EffectiveUserId::new("user")?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(format!("request-{number}"))?,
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
    }
    let owner = CoordinatorId::new("owner")?;
    let key = key();
    let lease = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(&key, &owner, Duration::from_secs(60))
        .await?
        .unwrap();
    let RingPreparationOutcome::Candidate(head) =
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(&key, &owner, lease.fence, NonZeroU16::new(1).unwrap())
            .await?
    else {
        panic!("expected head")
    };
    let timing = ExecutionTiming::new(
        Duration::from_millis(100),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(20),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(f.pool.clone())
        .claim(
            &key,
            &owner,
            lease.fence,
            &head,
            &WorkerId::new("worker")?,
            &LeaseToken::new("token")?,
            timing,
            handoff,
        )
        .await?
    else {
        panic!("expected claim")
    };
    let AttemptStartOutcome::Started(attempt) = PostgresAttemptStartRepository::new(f.pool.clone())
        .start(&claim)
        .await?
    else {
        panic!("expected start")
    };
    Ok((f, *attempt))
}
async fn snapshot(f: &PostgresFixture) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT jsonb_build_object('partitions', (SELECT jsonb_agg(p ORDER BY p.provider) FROM scheduler_partitions p), 'queues', (SELECT jsonb_agg(q ORDER BY q.ring_position) FROM scheduler_user_queues q), 'jobs', (SELECT jsonb_agg(j ORDER BY j.job_id) FROM scheduler_jobs j), 'capacity', (SELECT jsonb_agg(c) FROM scheduler_capacity c), 'rates', (SELECT jsonb_agg(r ORDER BY r.effective_user) FROM scheduler_user_rates r), 'outbox', (SELECT jsonb_agg(o ORDER BY o.delivery_id) FROM scheduler_outbox o), 'audit', (SELECT jsonb_agg(a ORDER BY a.audit_id) FROM scheduler_audit a))::text").fetch_one(&f.pool).await
}
async fn inject(
    f: &PostgresFixture,
    stage: &str,
    state: &str,
    failures: u16,
) -> Result<(), sqlx::Error> {
    let table = match stage {
        "outbox" => "scheduler_outbox",
        "audit" => "scheduler_audit",
        _ => panic!("unknown synthetic fault stage"),
    };
    assert!(["40001", "40P01", "23505"].contains(&state));
    sqlx::raw_sql(&format!("CREATE SEQUENCE outcome_retry_calls; CREATE FUNCTION outcome_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('outcome_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private database detail' USING ERRCODE = '{state}'; END IF; RETURN NEW; END $$; CREATE TRIGGER outcome_retry_fault BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION outcome_retry_fault()"))
        .execute(&f.pool).await?;
    Ok(())
}
async fn calls(f: &PostgresFixture) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT last_value FROM outcome_retry_calls")
        .fetch_one(&f.pool)
        .await
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Success,
    Failure,
    Cancel,
}
impl Kind {
    fn state(self) -> &'static str {
        match self {
            Self::Success => "succeeded",
            Self::Failure => "failed",
            Self::Cancel => "cancelled",
        }
    }
}
fn terminal_event(kind: Kind) -> CompletionEvent {
    CompletionEvent {
        event_type: EventType::new(format!("job.{}", kind.state())).unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![1, 2, 3],
    }
}
async fn request(
    f: &PostgresFixture,
    attempt: &StartedAttempt,
) -> Result<(), Box<dyn std::error::Error>> {
    let command = CancellationCommand {
        job_id: attempt.claim().job.id.clone(),
        actor: ActorId::new("operator")?,
        reason: ErrorCode::new("requested")?,
    };
    assert_eq!(
        PostgresCancellationRepository::new(f.pool.clone())
            .cancel(
                &command,
                &terminal_event(Kind::Cancel),
                OutboxLimits::new(1024)?
            )
            .await?,
        CancellationOutcome::Requested
    );
    Ok(())
}
#[derive(Debug, PartialEq, Eq)]
enum Observed {
    Recorded(bool, DeliveryId, TransitionVersion),
    Stale,
    NotStarted,
    Cancellation,
    Deadline,
}
async fn complete(
    repository: &PostgresTerminalCompletionRepository,
    kind: Kind,
    attempt: &StartedAttempt,
    event: &CompletionEvent,
    limits: OutboxLimits,
) -> Result<Observed, String> {
    match kind {
        Kind::Success => repository
            .complete_success(attempt, event, limits)
            .await
            .map(|outcome| match outcome {
                SuccessCompletionOutcome::Completed {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(false, delivery_id, transition_version),
                SuccessCompletionOutcome::AlreadyCompleted {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(true, delivery_id, transition_version),
                SuccessCompletionOutcome::StaleLease => Observed::Stale,
                SuccessCompletionOutcome::NotStarted => Observed::NotStarted,
                SuccessCompletionOutcome::CancellationRequested => Observed::Cancellation,
                SuccessCompletionOutcome::BusinessDeadlineElapsed => Observed::Deadline,
            })
            .map_err(|error| format!("{error:?}")),
        Kind::Failure => repository
            .complete_failure(attempt, event, limits)
            .await
            .map(|outcome| match outcome {
                FailureCompletionOutcome::Completed {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(false, delivery_id, transition_version),
                FailureCompletionOutcome::AlreadyCompleted {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(true, delivery_id, transition_version),
                FailureCompletionOutcome::StaleLease => Observed::Stale,
                FailureCompletionOutcome::NotStarted => Observed::NotStarted,
                FailureCompletionOutcome::CancellationRequested => Observed::Cancellation,
                FailureCompletionOutcome::BusinessDeadlineElapsed => Observed::Deadline,
            })
            .map_err(|error| format!("{error:?}")),
        Kind::Cancel => repository
            .acknowledge(attempt, event, limits)
            .await
            .map(|outcome| match outcome {
                StartedCancellationOutcome::Cancelled {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(false, delivery_id, transition_version),
                StartedCancellationOutcome::AlreadyCancelled {
                    delivery_id,
                    transition_version,
                } => Observed::Recorded(true, delivery_id, transition_version),
                StartedCancellationOutcome::StaleLease => Observed::Stale,
                StartedCancellationOutcome::NotStarted => Observed::NotStarted,
                StartedCancellationOutcome::NotRequested => Observed::Cancellation,
            })
            .map_err(|error| format!("{error:?}")),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_abort_retries_commit_one_receipt_head_advance_capacity_release_and_event()
-> Result<(), Box<dyn std::error::Error>> {
    for (kind, stage, state) in [
        (Kind::Success, "audit", "40001"),
        (Kind::Failure, "outbox", "40P01"),
        (Kind::Cancel, "audit", "40001"),
    ] {
        let (f, attempt) = fixture().await?;
        if matches!(kind, Kind::Cancel) {
            request(&f, &attempt).await?;
        }
        inject(&f, stage, state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresTerminalCompletionRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_micros(1)),
        );
        let event = terminal_event(kind);
        let limits = OutboxLimits::new(1024)?;
        let Observed::Recorded(false, delivery_id, version) =
            complete(&repository, kind, &attempt, &event, limits)
                .await
                .unwrap()
        else {
            panic!("expected receipt")
        };
        assert_eq!(version.get(), 2);
        let state: (String, bool, i32, i64, i32, i32, Option<i64>, i64, i64) = sqlx::query_as("SELECT j.state, j.lease_token IS NULL, j.previous_attempts, p.pending_count, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, c.pending_count FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) CROSS JOIN scheduler_capacity c WHERE j.job_id = 'job-1'").fetch_one(&f.pool).await?;
        assert_eq!(
            state,
            (kind.state().into(), true, 1, 1, 0, 0, Some(2), 1, 1)
        );
        let events: Vec<(String, Vec<u8>)> =
            sqlx::query_as("SELECT delivery_id, body FROM scheduler_outbox")
                .fetch_all(&f.pool)
                .await?;
        assert_eq!(
            events,
            vec![(delivery_id.as_str().into(), event.body.clone())]
        );
        let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_audit WHERE action IN ('job_succeeded', 'job_failed', 'worker_cancellation_acknowledged')").fetch_one(&f.pool).await?;
        assert_eq!(audits, 1);
        let before = snapshot(&f).await?;
        assert_eq!(
            complete(&repository, kind, &attempt, &event, limits)
                .await
                .unwrap(),
            Observed::Recorded(true, delivery_id, version)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_exhaustion_nonretryable_legacy_and_domain_failures_preserve_all_state()
-> Result<(), Box<dyn std::error::Error>> {
    for kind in [Kind::Success, Kind::Failure, Kind::Cancel] {
        for (state, legacy, expected_calls, expected_samples) in [
            ("40001", false, 3, 2),
            ("23505", false, 1, 0),
            ("40P01", true, 1, 0),
        ] {
            let (f, attempt) = fixture().await?;
            if matches!(kind, Kind::Cancel) {
                request(&f, &attempt).await?;
            }
            let before = snapshot(&f).await?;
            inject(&f, "audit", state, 10).await?;
            let samples = Arc::new(Samples::default());
            let repository = if legacy {
                PostgresTerminalCompletionRepository::new(f.pool.clone())
            } else {
                PostgresTerminalCompletionRepository::with_transaction_retry(
                    f.pool.clone(),
                    policy(samples.clone(), 3, Duration::from_micros(1)),
                )
            };
            assert_eq!(
                complete(
                    &repository,
                    kind,
                    &attempt,
                    &terminal_event(kind),
                    OutboxLimits::new(1024)?
                )
                .await,
                Err("Unavailable".into())
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(calls(&f).await?, expected_calls);
            assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
            assert_eq!(
                complete(
                    &repository,
                    kind,
                    &attempt,
                    &terminal_event(kind),
                    OutboxLimits::new(1)?
                )
                .await,
                Err("BodyTooLarge".into())
            );
            assert_eq!(snapshot(&f).await?, before);
            assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_backoff_revalidates_cancellation_expiry_and_competing_completion()
-> Result<(), Box<dyn std::error::Error>> {
    for race in [
        "drop",
        "expiry",
        "competing",
        "cancel-success",
        "cancel-failure",
        "ack-competing",
    ] {
        let kind = match race {
            "cancel-failure" => Kind::Failure,
            "ack-competing" => Kind::Cancel,
            _ => Kind::Success,
        };
        let (f, attempt) = fixture().await?;
        if matches!(kind, Kind::Cancel) {
            request(&f, &attempt).await?;
        }
        inject(&f, "outbox", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresTerminalCompletionRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let event = terminal_event(kind);
        let limits = OutboxLimits::new(1024)?;
        let mut transition = Box::pin(complete(&repository, kind, &attempt, &event, limits));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut transition => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        match race {
            "expiry" => {
                sqlx::query("UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second', handoff_expires_at = clock_timestamp() - interval '2 seconds' WHERE job_id = 'job-1'").execute(&f.pool).await?;
            }
            "cancel-success" | "cancel-failure" => {
                request(&f, &attempt).await?;
            }
            "competing" | "ack-competing" => {
                assert!(matches!(
                    PostgresSuccessCompletionRepository::new(f.pool.clone())
                        .complete_success(&attempt, &terminal_event(Kind::Success), limits)
                        .await?,
                    SuccessCompletionOutcome::Completed { .. }
                ));
            }
            "drop" => {}
            _ => unreachable!(),
        }
        let before = snapshot(&f).await?;
        if race == "drop" {
            drop(transition);
        } else {
            let result = tokio::time::timeout(Duration::from_secs(5), transition)
                .await?
                .unwrap();
            match race {
                "expiry" | "ack-competing" => assert_eq!(result, Observed::Stale),
                "cancel-failure" => assert_eq!(result, Observed::Cancellation),
                "competing" => assert!(matches!(result, Observed::Recorded(true, _, _))),
                "cancel-success" => {
                    assert!(matches!(result, Observed::Recorded(false, _, _)));
                    let succeeded: bool = sqlx::query_scalar("SELECT state = 'succeeded' AND NOT cancellation_requested FROM scheduler_jobs WHERE job_id = 'job-1'").fetch_one(&f.pool).await?;
                    assert!(succeeded);
                }
                _ => unreachable!(),
            }
            if race != "cancel-success" {
                assert_eq!(snapshot(&f).await?, before);
            }
        }
        if race == "drop" {
            assert_eq!(snapshot(&f).await?, before);
        }
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn live_retry_uses_fresh_readiness_and_releases_one_permit_without_changing_fifo_or_rates()
-> Result<(), Box<dyn std::error::Error>> {
    for state in ["40001", "40P01"] {
        let (f, attempt) = fixture().await?;
        let before = snapshot(&f).await?;
        inject(&f, "audit", state, 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresRetryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let delay = Duration::from_secs(2);
        let budget = RetryPolicy::new(3)?;
        let mut retry = repository.schedule_retry(&attempt, budget, delay);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut retry => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        let during: i64 =
            sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint")
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), retry).await??,
            RetryOutcome::Scheduled
        );
        let after_time: i64 =
            sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint")
                .fetch_one(&f.pool)
                .await?;
        let state: (String, i32, bool, i64, i64, i32, i32, Option<i64>, i64, i64) = sqlx::query_as("SELECT j.state, j.previous_attempts, j.lease_token IS NULL, j.transition_version, (extract(epoch FROM j.ready_at) * 1000000)::bigint, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, c.pending_count FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) CROSS JOIN scheduler_capacity c WHERE j.job_id = 'job-1'").fetch_one(&f.pool).await?;
        let ready = state.4;
        assert_eq!(
            (
                state.0.as_str(),
                state.1,
                state.2,
                state.3,
                state.5,
                state.6,
                state.7,
                state.8,
                state.9
            ),
            ("retry_wait", 1, true, 2, 0, 0, Some(1), 2, 2)
        );
        assert!(during + 2_000_000 <= ready && ready <= after_time + 2_000_000);
        let after = snapshot(&f).await?;
        let protected: bool = sqlx::query_scalar("SELECT ($1::jsonb -> 'rates') = ($2::jsonb -> 'rates') AND ($1::jsonb -> 'queues') = ($2::jsonb -> 'queues') AND ($1::jsonb -> 'capacity') = ($2::jsonb -> 'capacity') AND (($1::jsonb -> 'partitions' -> 0) - 'in_flight') = (($2::jsonb -> 'partitions' -> 0) - 'in_flight')").bind(&before).bind(&after).fetch_one(&f.pool).await?;
        assert!(protected);
        let counts: (i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit WHERE action = 'worker_retry')").fetch_one(&f.pool).await?;
        assert_eq!(counts, (0, 1));
        assert_eq!(
            repository.schedule_retry(&attempt, budget, delay).await?,
            RetryOutcome::StaleLease
        );
        assert_eq!(snapshot(&f).await?, after);
        assert_eq!(calls(&f).await?, 2);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn live_retry_exhaustion_nonretryable_legacy_and_domain_refusals_preserve_started_state()
-> Result<(), Box<dyn std::error::Error>> {
    for (state, legacy, expected_calls, expected_samples) in [
        ("40001", false, 3, 2),
        ("23505", false, 1, 0),
        ("40P01", true, 1, 0),
    ] {
        let (f, attempt) = fixture().await?;
        let before = snapshot(&f).await?;
        inject(&f, "audit", state, 10).await?;
        let samples = Arc::new(Samples::default());
        let repository = if legacy {
            PostgresRetryRepository::new(f.pool.clone())
        } else {
            PostgresRetryRepository::with_transaction_retry(
                f.pool.clone(),
                policy(samples.clone(), 3, Duration::from_micros(1)),
            )
        };
        assert_eq!(
            repository
                .schedule_retry(&attempt, RetryPolicy::new(3)?, Duration::from_secs(2))
                .await,
            Err(RetryError::Unavailable)
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(calls(&f).await?, expected_calls);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
        assert_eq!(
            repository
                .schedule_retry(&attempt, RetryPolicy::new(3)?, Duration::ZERO)
                .await,
            Err(RetryError::InvalidDelay)
        );
        assert_eq!(
            repository
                .schedule_retry(&attempt, RetryPolicy::new(1)?, Duration::from_secs(2))
                .await?,
            RetryOutcome::AttemptsExhausted
        );
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), expected_samples);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn live_retry_backoff_rechecks_cancellation_completion_expiry_and_deadline_window()
-> Result<(), Box<dyn std::error::Error>> {
    for race in ["drop", "cancel", "complete", "expiry", "deadline"] {
        let (f, attempt) = fixture().await?;
        inject(&f, "audit", "40001", 1).await?;
        let samples = Arc::new(Samples::default());
        let repository = PostgresRetryRepository::with_transaction_retry(
            f.pool.clone(),
            policy(samples.clone(), 3, Duration::from_secs(3)),
        );
        let mut retry =
            repository.schedule_retry(&attempt, RetryPolicy::new(3)?, Duration::from_secs(2));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! { result = &mut retry => panic!("returned before backoff: {result:?}"), _ = samples.sampled.notified() => {} }
        }).await?;
        match race {
            "cancel" => {
                request(&f, &attempt).await?;
            }
            "complete" => {
                assert!(matches!(
                    PostgresSuccessCompletionRepository::new(f.pool.clone())
                        .complete_success(
                            &attempt,
                            &terminal_event(Kind::Success),
                            OutboxLimits::new(1024)?
                        )
                        .await?,
                    SuccessCompletionOutcome::Completed { .. }
                ));
            }
            "expiry" => {
                sqlx::query("UPDATE scheduler_jobs SET lease_expires_at = clock_timestamp() - interval '1 second', handoff_expires_at = clock_timestamp() - interval '2 seconds' WHERE job_id = 'job-1'").execute(&f.pool).await?;
            }
            "deadline" => {
                sqlx::query("UPDATE scheduler_jobs SET expires_at = clock_timestamp() + interval '1 second' WHERE job_id = 'job-1'").execute(&f.pool).await?;
            }
            "drop" => {}
            _ => unreachable!(),
        }
        let before = snapshot(&f).await?;
        if race == "drop" {
            drop(retry);
        } else {
            let outcome = tokio::time::timeout(Duration::from_secs(5), retry).await??;
            assert_eq!(
                outcome,
                match race {
                    "cancel" => RetryOutcome::CancellationRequested,
                    "complete" | "expiry" => RetryOutcome::StaleLease,
                    "deadline" => RetryOutcome::BusinessDeadlineElapsed,
                    _ => unreachable!(),
                }
            );
        }
        assert_eq!(snapshot(&f).await?, before);
        assert_eq!(samples.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}
