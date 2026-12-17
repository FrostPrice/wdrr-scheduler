#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;
#[path = "../../wdrr-scheduler-postgres/tests/support/release.rs"]
mod release;

use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use postgres::PostgresFixture;
use sqlx::PgPool;
use wdrr_scheduler_core::{
    AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, AttemptStartOutcome,
    AttemptStartRepository, CancellationCommand, CancellationOutcome, CancellationRepository,
    ClaimOutcome, ClaimRepository, ClaimTiming, ClaimedJob, CompletionEvent, CoordinatorId,
    CoordinatorRepository, DeclineOutcome, DeclineRepository, EffectiveUserId, ErrorCode,
    EventType, ExecutionTiming, HandlerFuture, HandlerOutcome, HandoffLimits, JobCost, JobHandler,
    JobId, JobPayload, LeaseToken, NamespaceId, NewJob, OutboxLimits, PartitionKey, ProviderId,
    ProviderLimits, RetryPolicy, RingPreparationOutcome, RingPreparationRepository, StartedAttempt,
    StartedCancellationOutcome, SuccessCompletionOutcome, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresAttemptStartRepository, PostgresCancellationRepository,
    PostgresClaimRepository, PostgresCoordinatorRepository, PostgresDeclineRepository,
    PostgresFailureCompletionRepository, PostgresRetryRepository,
    PostgresRingPreparationRepository, PostgresSuccessCompletionRepository, migrate_postgres,
};
use wdrr_scheduler_runtime::{ClaimExecutionOutcome, ClaimWorker, WorkerDecisions};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

fn timing() -> ExecutionTiming {
    ExecutionTiming::new(
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap()
}

// These composed regressions deliberately use natural database lease expiry.
// The timeout below is a deadlock guard, not a recovery latency assertion.
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn single_slot_lost_handoff_recovers_other_user_and_fifo_successors()
-> Result<(), Box<dyn std::error::Error>> {
    single_slot_recovery(false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn single_slot_lost_started_worker_recovers_other_user_and_fifo_successors()
-> Result<(), Box<dyn std::error::Error>> {
    single_slot_recovery(true).await
}

struct RecordingSuccess(std::sync::Mutex<Vec<(String, u32)>>);

impl JobHandler for RecordingSuccess {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            self.0.lock().unwrap().push((
                attempt.claim().job.id.as_str().to_owned(),
                attempt.attempt_number().get(),
            ));
            HandlerOutcome::Succeeded
        })
    }
}

async fn single_slot_claim(
    fixture: &PostgresFixture,
    ordinal: u16,
) -> Result<ClaimOutcome, Box<dyn std::error::Error>> {
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .expect("same owner can reacquire after natural expiry")
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing(),
    )?;
    for _ in 0..8 {
        if let RingPreparationOutcome::Candidate(head) = ring
            .prepare(
                &key(),
                &owner,
                fence,
                NonZeroU16::new(3).unwrap(),
                ClaimTiming::new(timing(), handoff).unwrap(),
            )
            .await?
        {
            return Ok(PostgresClaimRepository::new(fixture.pool.clone())
                .claim(
                    &key(),
                    &owner,
                    fence,
                    &head,
                    &WorkerId::new(format!("ready-{ordinal}"))?,
                    &LeaseToken::new(format!("fresh-{ordinal}"))?,
                    ClaimTiming::new(timing(), handoff).unwrap(),
                )
                .await?);
        }
    }
    panic!("ready user must become a candidate within bounded ring visits")
}

async fn admit_other_user(fixture: &PostgresFixture) -> Result<(), Box<dyn std::error::Error>> {
    let other = NewJob {
        id: JobId::new("other-job")?,
        partition: key(),
        effective_user: EffectiveUserId::new("other-user")?,
        original_user: None,
        application_reference: ApplicationReferenceId::new("other-request")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(
        PostgresAdmissionRepository::new(fixture.pool.clone())
            .admit(&other)
            .await?,
        AdmissionOutcome::Accepted
    );
    Ok(())
}

async fn single_slot_recovery(started: bool) -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{HandoffRecoveryRepository, StartedLeaseRecoveryRepository};
    use wdrr_scheduler_postgres::{
        PostgresHandoffRecoveryRepository, PostgresStartedLeaseRecoveryRepository,
    };

    let fixture = PostgresFixture::start().await?;
    let lost = seed_and_claim(&fixture).await?;
    admit_other_user(&fixture).await?;
    if started {
        assert!(matches!(
            PostgresAttemptStartRepository::new(fixture.pool.clone())
                .start(&lost)
                .await?,
            AttemptStartOutcome::Started(_)
        ));
    }
    assert_eq!(
        single_slot_claim(&fixture, 1).await?,
        ClaimOutcome::CapacityUnavailable
    );
    let counters: (i32, i32, bool) = sqlx::query_as(
        "SELECT in_flight, unstarted, provider_next_slot_at IS NOT NULL FROM scheduler_partitions",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (1, i32::from(!started), started));
    let rate_sql = "SELECT provider_next_slot_at::text, \
        (SELECT next_allowed_at::text FROM scheduler_user_rates WHERE effective_user = 'user') \
        FROM scheduler_partitions";
    let rate_slots: (Option<String>, Option<String>) =
        sqlx::query_as(rate_sql).fetch_one(&fixture.pool).await?;
    let handoffs = PostgresHandoffRecoveryRepository::new(fixture.pool.clone());
    let leases = PostgresStartedLeaseRecoveryRepository::new(fixture.pool.clone());
    let limit = NonZeroU16::new(1).unwrap();
    let policy = RetryPolicy::new(2)?;
    let delay = Duration::from_millis(10);
    assert!(handoffs.recover_expired(limit).await?.recovered.is_empty());
    assert!(
        leases
            .recover_expired(limit, policy, delay)
            .await?
            .retried
            .is_empty()
    );
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let recovered = if started {
                leases.recover_expired(limit, policy, delay).await?.retried
            } else {
                handoffs
                    .recover_expired(limit)
                    .await?
                    .recovered
                    .into_iter()
                    .map(|item| item.job_id)
                    .collect()
            };
            if !recovered.is_empty() {
                assert_eq!(recovered, vec![lost.job.id.clone()]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    assert!(handoffs.recover_expired(limit).await?.recovered.is_empty());
    assert!(
        leases
            .recover_expired(limit, policy, delay)
            .await?
            .retried
            .is_empty()
    );
    let recovered_slots: (Option<String>, Option<String>) =
        sqlx::query_as(rate_sql).fetch_one(&fixture.pool).await?;
    assert_eq!(
        recovered_slots, rate_slots,
        "recovery cannot charge or refund start slots"
    );
    let recovered_state: (String, i32, i32, i32, i64, i64, i64) = sqlx::query_as(
        "SELECT j.state,j.previous_attempts,p.in_flight,p.unstarted,p.pending_count, \
         q.pending_count,q.head_sequence FROM scheduler_jobs j \
         JOIN scheduler_partitions p USING(namespace,tenant,provider) \
         JOIN scheduler_user_queues q USING(namespace,tenant,provider,effective_user) \
         WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        recovered_state,
        (
            if started { "retry_wait" } else { "pending" }.into(),
            i32::from(started),
            0,
            0,
            3,
            2,
            1,
        )
    );
    let handler = RecordingSuccess(std::sync::Mutex::new(vec![]));
    assert_eq!(
        run_with_policy(&fixture, &lost, &handler, policy).await?,
        ClaimExecutionOutcome::StaleLease
    );
    assert!(handler.0.lock().unwrap().is_empty());
    // The full-capacity visit left the other user at the cursor. Recovery must
    // not rewind it or allow the first user's successor to bypass its head.
    for (ordinal, expected) in [(2, "other-job"), (3, "job-1"), (4, "job-2")] {
        if ordinal == 3 {
            tokio::time::sleep(delay).await;
        }
        let ClaimOutcome::Claimed(claim) = single_slot_claim(&fixture, ordinal).await? else {
            panic!("recovered slot must permit progress")
        };
        assert_eq!(claim.job.id.as_str(), expected);
        assert_ne!(claim.lease_token, lost.lease_token);
        assert!(matches!(
            run_with_policy(&fixture, &claim, &handler, policy).await?,
            ClaimExecutionOutcome::Succeeded(_)
        ));
    }
    assert_eq!(
        *handler.0.lock().unwrap(),
        vec![
            ("other-job".into(), 1),
            ("job-1".into(), if started { 2 } else { 1 }),
            ("job-2".into(), 1)
        ]
    );
    let final_counts: (i64, i32, i32, i64, i64, i64) = sqlx::query_as("SELECT p.pending_count,p.in_flight,p.unstarted,c.pending_count,(SELECT count(*) FROM scheduler_outbox),(SELECT count(*) FROM scheduler_jobs WHERE state = 'succeeded') FROM scheduler_partitions p CROSS JOIN scheduler_capacity c").fetch_one(&fixture.pool).await?;
    assert_eq!(final_counts, (0, 0, 0, 0, 3, 3));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT sum(pending_count)::bigint FROM scheduler_user_queues"
        )
        .fetch_one(&fixture.pool)
        .await?,
        0
    );
    Ok(())
}

async fn seed_and_claim(
    fixture: &PostgresFixture,
) -> Result<ClaimedJob, Box<dyn std::error::Error>> {
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 1, 1)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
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
        assert_eq!(admission.admit(&job).await?, AdmissionOutcome::Accepted);
    }
    let owner = CoordinatorId::new("coordinator")?;
    let fence = PostgresCoordinatorRepository::new(fixture.pool.clone())
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing(),
    )?;
    let mut candidate = None;
    for _ in 0..3 {
        if let RingPreparationOutcome::Candidate(head) = ring
            .prepare(
                &key(),
                &owner,
                fence,
                NonZeroU16::new(3).unwrap(),
                ClaimTiming::new(timing(), handoff).unwrap(),
            )
            .await?
        {
            candidate = Some(head);
            break;
        }
    }
    let candidate = candidate.expect("pending head must become candidate");
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &key(),
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new("lease-1")?,
            ClaimTiming::new(timing(), handoff).unwrap(),
        )
        .await?
    else {
        panic!("prepared head must be claimable")
    };
    Ok(*claim)
}

struct ProbeHandler {
    pool: PgPool,
    outcome: HandlerOutcome,
    pending: bool,
    cancel_during_call: bool,
    calls: AtomicUsize,
}

impl JobHandler for ProbeHandler {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let (attempts, marked): (i32, bool) = sqlx::query_as(
                "SELECT previous_attempts, attempt_started_at IS NOT NULL FROM scheduler_jobs WHERE job_id = 'job-1'",
            ).fetch_one(&self.pool).await.unwrap();
            assert_eq!((attempts, marked), (1, true));
            if self.cancel_during_call {
                let command = CancellationCommand {
                    job_id: JobId::new("job-1").unwrap(),
                    actor: wdrr_scheduler_core::ActorId::new("application").unwrap(),
                    reason: ErrorCode::new("requested").unwrap(),
                };
                let event = CompletionEvent {
                    event_type: EventType::new("job.cancelled").unwrap(),
                    payload_version: NonZeroU16::new(1).unwrap(),
                    body: vec![3],
                };
                assert_eq!(
                    PostgresCancellationRepository::new(self.pool.clone())
                        .cancel(&command, &event, OutboxLimits::new(1024).unwrap())
                        .await
                        .unwrap(),
                    CancellationOutcome::Requested
                );
            }
            if self.pending {
                std::future::pending::<()>().await;
            }
            self.outcome.clone()
        })
    }
}

struct Decisions;

impl WorkerDecisions for Decisions {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        Ok(CompletionEvent {
            event_type: EventType::new("job.succeeded").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![1],
        })
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Ok(CompletionEvent {
            event_type: EventType::new("job.failed").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![2],
        })
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Ok(CompletionEvent {
            event_type: EventType::new("job.cancelled").unwrap(),
            payload_version: NonZeroU16::new(1).unwrap(),
            body: vec![3],
        })
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        Ok(Duration::from_secs(1))
    }
}

async fn run(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
    handler: &ProbeHandler,
) -> Result<ClaimExecutionOutcome, Box<dyn std::error::Error>> {
    run_with_policy(fixture, claim, handler, RetryPolicy::new(2)?).await
}

async fn run_with_policy(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
    handler: &dyn JobHandler,
    retry_policy: RetryPolicy,
) -> Result<ClaimExecutionOutcome, Box<dyn std::error::Error>> {
    run_with_decisions(fixture, claim, handler, retry_policy, &Decisions).await
}

async fn run_with_decisions(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
    handler: &dyn JobHandler,
    retry_policy: RetryPolicy,
    decisions: &dyn WorkerDecisions,
) -> Result<ClaimExecutionOutcome, Box<dyn std::error::Error>> {
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    run_with_start(fixture, claim, handler, retry_policy, decisions, &start).await
}

async fn run_with_start(
    fixture: &PostgresFixture,
    claim: &ClaimedJob,
    handler: &dyn JobHandler,
    retry_policy: RetryPolicy,
    decisions: &dyn WorkerDecisions,
    start: &dyn AttemptStartRepository,
) -> Result<ClaimExecutionOutcome, Box<dyn std::error::Error>> {
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let worker = ClaimWorker {
        start,
        decline: &decline,
        success: &success,
        failure: &failure,
        retry: &retry,
        cancellation: &failure,
        handler,
        decisions,
        timing: timing(),
        retry_policy,
        outbox_limits: OutboxLimits::new(1024)?,
    };
    Ok(worker.execute(claim).await?)
}

fn handler(fixture: &PostgresFixture, outcome: HandlerOutcome, pending: bool) -> ProbeHandler {
    ProbeHandler {
        pool: fixture.pool.clone(),
        outcome,
        pending,
        cancel_during_call: false,
        calls: AtomicUsize::new(0),
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retryable_result_acknowledges_started_cancellation_without_waiting_for_lease_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let mut handler = handler(
        &fixture,
        HandlerOutcome::Retryable {
            code: ErrorCode::new("temporary")?,
        },
        false,
    );
    handler.cancel_during_call = true;
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Cancelled(StartedCancellationOutcome::Cancelled { .. })
    ));
    let state: (String, Option<String>, i32) = sqlx::query_as(
        "SELECT j.state, j.lease_token, p.in_flight FROM scheduler_jobs j \
         CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("cancelled".into(), None, 0));
    let events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(events, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn confirmed_success_after_cancel_request_records_success()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let mut handler = handler(&fixture, HandlerOutcome::Succeeded, false);
    handler.cancel_during_call = true;
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
    ));
    let state: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(state, "succeeded");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_failure_acknowledges_started_cancellation()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let mut handler = handler(
        &fixture,
        HandlerOutcome::TerminalFailure {
            code: ErrorCode::new("failed")?,
        },
        false,
    );
    handler.cancel_during_call = true;
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Cancelled(StartedCancellationOutcome::Cancelled { .. })
    ));
    let state: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(state, "cancelled");
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn worker_starts_before_handler_and_completes_with_outbox()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = handler(&fixture, HandlerOutcome::Succeeded, false);
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
    ));
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    let (state, token): (String, Option<String>) =
        sqlx::query_as("SELECT state, lease_token FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!((state.as_str(), token), ("succeeded", None));
    let head: Option<i64> = sqlx::query_scalar(
        "SELECT head_sequence FROM scheduler_user_queues WHERE effective_user = 'user'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(head, Some(2));
    let events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(events, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn retryable_result_preserves_head_and_releases_permit()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = handler(
        &fixture,
        HandlerOutcome::Retryable {
            code: ErrorCode::new("temporary")?,
        },
        false,
    );
    assert_eq!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Retried(wdrr_scheduler_core::RetryOutcome::Scheduled)
    );
    let (state, token): (String, Option<String>) =
        sqlx::query_as("SELECT state, lease_token FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!((state.as_str(), token), ("retry_wait", None));
    let (head, in_flight): (Option<i64>, i32) = sqlx::query_as(
        "SELECT q.head_sequence, p.in_flight FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!((head, in_flight), (Some(1), 0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn handler_budget_exhaustion_leaves_started_lease_for_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = handler(&fixture, HandlerOutcome::Succeeded, true);
    assert_eq!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::HandlerTimedOut
    );
    // The original call has an uncertain result. Replaying this token
    // must recognize the start marker without invoking the handler again.
    assert_eq!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::StartAmbiguous
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    let (state, marked, in_flight): (String, bool, i32) = sqlx::query_as(
        "SELECT j.state, j.attempt_started_at IS NOT NULL, p.in_flight FROM scheduler_jobs j CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-1'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!((state.as_str(), marked, in_flight), ("leased", true, 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_before_start_never_calls_handler_or_declines()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let command = CancellationCommand {
        job_id: claim.job.id.clone(),
        actor: wdrr_scheduler_core::ActorId::new("application")?,
        reason: ErrorCode::new("cancelled")?,
    };
    let event = CompletionEvent {
        event_type: EventType::new("job.cancelled")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![3],
    };
    assert!(matches!(
        PostgresCancellationRepository::new(fixture.pool.clone())
            .cancel(&command, &event, OutboxLimits::new(1024)?)
            .await?,
        CancellationOutcome::Cancelled { .. }
    ));
    let handler = handler(&fixture, HandlerOutcome::Succeeded, false);
    assert_eq!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::StaleLease
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        PostgresDeclineRepository::new(fixture.pool.clone())
            .decline(&claim)
            .await?,
        DeclineOutcome::StaleLease
    );
    let (state, requested, token): (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, cancellation_requested, lease_token FROM scheduler_jobs WHERE job_id = 'job-1'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(
        (state.as_str(), requested, token.as_deref()),
        ("cancelled", false, None)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn cancellation_after_start_keeps_the_live_lease_for_safe_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    assert!(matches!(
        PostgresAttemptStartRepository::new(fixture.pool.clone())
            .start(&claim)
            .await?,
        AttemptStartOutcome::Started(_)
    ));
    let command = CancellationCommand {
        job_id: claim.job.id.clone(),
        actor: wdrr_scheduler_core::ActorId::new("application")?,
        reason: ErrorCode::new("cancelled")?,
    };
    let event = CompletionEvent {
        event_type: EventType::new("job.cancelled")?,
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![3],
    };
    assert_eq!(
        PostgresCancellationRepository::new(fixture.pool.clone())
            .cancel(&command, &event, OutboxLimits::new(1024)?)
            .await?,
        CancellationOutcome::Requested
    );
    let state: (String, bool, Option<String>, i32) = sqlx::query_as(
        "SELECT j.state, j.cancellation_requested, j.lease_token, p.in_flight \
         FROM scheduler_jobs j CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(state, ("leased".into(), true, Some("lease-1".into()), 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn terminal_failure_writes_one_event_and_advances_fifo()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = handler(
        &fixture,
        HandlerOutcome::TerminalFailure {
            code: ErrorCode::new("synthetic-terminal")?,
        },
        false,
    );
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Failed(
            wdrr_scheduler_core::FailureCompletionOutcome::Completed { .. }
        )
    ));
    let state: String =
        sqlx::query_scalar("SELECT state FROM scheduler_jobs WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(state, "failed");
    let (head, in_flight): (Option<i64>, i32) = sqlx::query_as(
        "SELECT q.head_sequence, p.in_flight FROM scheduler_user_queues q CROSS JOIN scheduler_partitions p",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!((head, in_flight), (Some(2), 0));
    let events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox WHERE job_id = 'job-1'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(events, 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn exhausted_retry_budget_uses_terminal_failure_transition()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = handler(
        &fixture,
        HandlerOutcome::Retryable {
            code: ErrorCode::new("temporary")?,
        },
        false,
    );
    assert!(matches!(
        run_with_policy(&fixture, &claim, &handler, RetryPolicy::new(1)?).await?,
        ClaimExecutionOutcome::Failed(
            wdrr_scheduler_core::FailureCompletionOutcome::Completed { .. }
        )
    ));
    let (state, attempts): (String, i32) = sqlx::query_as(
        "SELECT state, previous_attempts FROM scheduler_jobs WHERE job_id = 'job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!((state.as_str(), attempts), ("failed", 1));
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn blocked_prestart_declines_without_calling_handler()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    sqlx::query("UPDATE scheduler_user_queues SET held = true WHERE effective_user = 'user'")
        .execute(&fixture.pool)
        .await?;
    let handler = handler(&fixture, HandlerOutcome::Succeeded, false);
    assert!(matches!(
        run(&fixture, &claim, &handler).await?,
        ClaimExecutionOutcome::Declined {
            block: wdrr_scheduler_core::AttemptStartBlock::QueueHeld,
            truncated_credit: 0,
        }
    ));
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
    let (state, token, in_flight, unstarted): (String, Option<String>, i32, i32) = sqlx::query_as(
        "SELECT j.state, j.lease_token, p.in_flight, p.unstarted FROM scheduler_jobs j CROSS JOIN scheduler_partitions p WHERE j.job_id = 'job-1'",
    ).fetch_one(&fixture.pool).await?;
    assert_eq!(
        (state.as_str(), token, in_flight, unstarted),
        ("pending", None, 0, 0)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn worker_declines_displaced_handoff_behind_a_restored_head()
-> Result<(), Box<dyn std::error::Error>> {
    decline_displaced_handoff(false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn worker_declines_displaced_handoff_after_the_restored_head_leaves()
-> Result<(), Box<dyn std::error::Error>> {
    decline_displaced_handoff(true).await
}

async fn decline_displaced_handoff(remove_head: bool) -> Result<(), Box<dyn std::error::Error>> {
    use wdrr_scheduler_core::{
        ActorId, QueueRepairCommand, QueueRepairOutcome, QueueRepairRepository, ReconciliationLimit,
    };
    use wdrr_scheduler_postgres::PostgresQueueRepairRepository;
    let f = PostgresFixture::start().await?;
    let claim = seed_and_claim(&f).await?;
    // Reproduce a legacy handoff on the second active job. The job ID and
    // token remain valid, but repair discards the visit that paid for it.
    sqlx::raw_sql(
        "UPDATE scheduler_jobs SET user_sequence=3 WHERE job_id='job-1';
         UPDATE scheduler_user_queues SET next_sequence=4, head_sequence=3;",
    )
    .execute(&f.pool)
    .await?;
    let repair = PostgresQueueRepairRepository::new(f.pool.clone())
        .repair_queue(&QueueRepairCommand {
            partition: key(),
            effective_user: claim.job.effective_user.clone(),
            actor: ActorId::new("operator")?,
            reason: ErrorCode::new("drift")?,
            limit: ReconciliationLimit::new(2)?,
        })
        .await?;
    assert!(
        matches!(repair, QueueRepairOutcome::Repaired { corrected, .. } if corrected.head == Some(2))
    );
    if remove_head {
        let cancelled = PostgresCancellationRepository::new(f.pool.clone())
            .cancel(
                &CancellationCommand {
                    job_id: JobId::new("job-2")?,
                    actor: ActorId::new("application")?,
                    reason: ErrorCode::new("cancelled")?,
                },
                &CompletionEvent {
                    event_type: EventType::new("job.cancelled")?,
                    payload_version: NonZeroU16::MIN,
                    body: vec![],
                },
                OutboxLimits::new(1024)?,
            )
            .await?;
        assert!(matches!(cancelled, CancellationOutcome::Cancelled { .. }));
    }
    admit_other_user(&f).await?;
    let handler = handler(&f, HandlerOutcome::Succeeded, false);
    let mut stale = claim.clone();
    stale.lease_token = LeaseToken::new("wrong-token")?;
    assert_eq!(
        run(&f, &stale, &handler).await?,
        ClaimExecutionOutcome::StaleLease
    );
    assert_eq!(
        single_slot_claim(&f, 1).await?,
        ClaimOutcome::CapacityUnavailable
    );
    // Decline must finish even when the pool cannot clean up a dropped
    // start transaction. Its partition, rate, queue and job locks must be free.
    let (pool, cleanup) = release::gated_pool(&f).await?;
    let start = PostgresAttemptStartRepository::new(pool.clone());
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        run_with_start(
            &f,
            &claim,
            &handler,
            RetryPolicy::new(2)?,
            &Decisions,
            &start,
        ),
    )
    .await;
    cleanup.add_permits(1);
    pool.close().await;
    assert_eq!(
        result??,
        ClaimExecutionOutcome::Declined {
            block: wdrr_scheduler_core::AttemptStartBlock::DisplacedHandoff,
            truncated_credit: 1,
        }
    );
    assert_eq!(
        run(&f, &claim, &handler).await?,
        ClaimExecutionOutcome::StaleLease
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
    let state: (i32, i32, i64, i64, bool, i64) = sqlx::query_as(
        "SELECT in_flight, unstarted, head_sequence, deficit,
            provider_next_slot_at IS NULL AND NOT EXISTS
                (SELECT FROM scheduler_user_rates WHERE next_allowed_at IS NOT NULL),
            (SELECT count(*) FROM scheduler_audit WHERE action='unstarted_decline'
                AND reason='truncated_credit=1' AND actor='worker')
         FROM scheduler_partitions CROSS JOIN scheduler_user_queues WHERE effective_user='user'",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (0, 0, if remove_head { 3 } else { 2 }, 0, true, 1));
    let ClaimOutcome::Claimed(next) = single_slot_claim(&f, 2).await? else {
        panic!("the waiting user must acquire the released slot without a recovery pass")
    };
    assert_eq!(next.job.id.as_str(), "other-job");
    Ok(())
}

/// The application catches its own transport timeout and chooses a generic
/// outcome. The scheduler sees that outcome before its outer budget expires.
struct ApplicationTimeoutHandler {
    outcome: HandlerOutcome,
    calls: AtomicUsize,
}
impl JobHandler for ApplicationTimeoutHandler {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let transport_result =
                tokio::time::timeout(Duration::from_millis(5), std::future::pending::<()>()).await;
            assert!(transport_result.is_err());
            self.outcome.clone()
        })
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_timeout_can_report_retryable_before_handler_budget_expires()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = ApplicationTimeoutHandler {
        outcome: HandlerOutcome::Retryable {
            code: ErrorCode::new("application-timeout")?,
        },
        calls: AtomicUsize::new(0),
    };
    assert!(matches!(
        run_with_policy(&fixture, &claim, &handler, RetryPolicy::new(2)?).await?,
        ClaimExecutionOutcome::Retried(_)
    ));
    let row: (String, i32, i32, i32, i64, i64) = sqlx::query_as(
        "SELECT j.state,j.previous_attempts,p.in_flight,p.unstarted,q.head_sequence, \
         (SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs j \
         JOIN scheduler_user_queues q USING(namespace,tenant,provider,effective_user) \
         JOIN scheduler_partitions p USING(namespace,tenant,provider) WHERE j.job_id='job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(row, ("retry_wait".into(), 1, 0, 0, 1, 0));
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn application_timeout_can_report_terminal_before_handler_budget_expires()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    let handler = ApplicationTimeoutHandler {
        outcome: HandlerOutcome::TerminalFailure {
            code: ErrorCode::new("application-timeout")?,
        },
        calls: AtomicUsize::new(0),
    };
    assert!(matches!(
        run_with_policy(&fixture, &claim, &handler, RetryPolicy::new(2)?).await?,
        ClaimExecutionOutcome::Failed(_)
    ));
    let row: (String, i32, i32, i32, i64, i64) = sqlx::query_as(
        "SELECT j.state,j.previous_attempts,p.in_flight,p.unstarted,q.head_sequence, \
         (SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs j \
         JOIN scheduler_user_queues q USING(namespace,tenant,provider,effective_user) \
         JOIN scheduler_partitions p USING(namespace,tenant,provider) WHERE j.job_id='job-1'",
    )
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(row, ("failed".into(), 1, 0, 0, 2, 1));
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    Ok(())
}

struct JitterSample {
    value: u64,
    calls: AtomicUsize,
}
impl wdrr_scheduler_runtime::RetryJitterSource for JitterSample {
    fn next_jitter(&self) -> u64 {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.value
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn live_backoff_jitter_endpoints_reach_durable_readiness_without_fifo_or_quota_changes()
-> Result<(), Box<dyn std::error::Error>> {
    for (sample, delay_us) in [(0, 1_000_000_i64), (u64::MAX, 2_000_000)] {
        let fixture = PostgresFixture::start().await?;
        let claim = seed_and_claim(&fixture).await?;
        let handler = handler(
            &fixture,
            HandlerOutcome::Retryable {
                code: ErrorCode::new("temporary")?,
            },
            false,
        );
        let jitter = JitterSample {
            value: sample,
            calls: AtomicUsize::new(0),
        };
        let decisions = wdrr_scheduler_runtime::BackoffDecisions {
            events: &Decisions,
            backoff: wdrr_scheduler_core::RetryBackoff::new(
                Duration::from_secs(2),
                Duration::from_secs(8),
            )?,
            jitter: &jitter,
        };
        let before: i64 =
            sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint")
                .fetch_one(&fixture.pool)
                .await?;
        assert_eq!(
            run_with_decisions(&fixture, &claim, &handler, RetryPolicy::new(2)?, &decisions)
                .await?,
            ClaimExecutionOutcome::Retried(wdrr_scheduler_core::RetryOutcome::Scheduled)
        );
        let after: i64 =
            sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint")
                .fetch_one(&fixture.pool)
                .await?;
        let (state, attempts, token, ready): (String, i32, Option<String>, i64) = sqlx::query_as("SELECT state, previous_attempts, lease_token, (extract(epoch FROM ready_at) * 1000000)::bigint FROM scheduler_jobs WHERE job_id = 'job-1'").fetch_one(&fixture.pool).await?;
        assert_eq!((state.as_str(), attempts, token), ("retry_wait", 1, None));
        assert!(before + delay_us <= ready && ready <= after + delay_us);
        let counts: (i64, i32, i32, Option<i64>, i64, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_capacity c").fetch_one(&fixture.pool).await?;
        assert_eq!(counts, (2, 0, 0, Some(1), 2, 2));
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(events, 0);
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        assert_eq!(jitter.calls.load(Ordering::SeqCst), 1);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn live_backoff_preserves_exhausted_budget_and_deadline_refusal()
-> Result<(), Box<dyn std::error::Error>> {
    for exhausted in [true, false] {
        let fixture = PostgresFixture::start().await?;
        let claim = seed_and_claim(&fixture).await?;
        let handler = handler(
            &fixture,
            HandlerOutcome::Retryable {
                code: ErrorCode::new("temporary")?,
            },
            false,
        );
        let jitter = JitterSample {
            value: u64::MAX,
            calls: AtomicUsize::new(0),
        };
        let decisions = wdrr_scheduler_runtime::BackoffDecisions {
            events: &Decisions,
            backoff: wdrr_scheduler_core::RetryBackoff::new(
                Duration::from_secs(14_400),
                Duration::from_secs(14_400),
            )?,
            jitter: &jitter,
        };
        let outcome = run_with_decisions(
            &fixture,
            &claim,
            &handler,
            RetryPolicy::new(if exhausted { 1 } else { 2 })?,
            &decisions,
        )
        .await?;
        if exhausted {
            assert!(matches!(outcome, ClaimExecutionOutcome::Failed(_)));
        } else {
            assert_eq!(
                outcome,
                ClaimExecutionOutcome::Retried(
                    wdrr_scheduler_core::RetryOutcome::BusinessDeadlineElapsed
                )
            );
        }
        let (state, attempts, leased): (String, i32, bool) = sqlx::query_as("SELECT state, previous_attempts, lease_token IS NOT NULL FROM scheduler_jobs WHERE job_id = 'job-1'").fetch_one(&fixture.pool).await?;
        assert_eq!(
            (state.as_str(), attempts, leased),
            (if exhausted { "failed" } else { "leased" }, 1, !exhausted)
        );
        let counts: (i64, i32, i32, Option<i64>, i64) = sqlx::query_as("SELECT p.pending_count, p.in_flight, p.unstarted, q.head_sequence, c.pending_count FROM scheduler_partitions p CROSS JOIN scheduler_user_queues q CROSS JOIN scheduler_capacity c").fetch_one(&fixture.pool).await?;
        assert_eq!(
            counts,
            if exhausted {
                (1, 0, 0, Some(2), 1)
            } else {
                (2, 1, 0, Some(1), 2)
            }
        );
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(events, i64::from(exhausted));
        assert_eq!(jitter.calls.load(Ordering::SeqCst), usize::from(!exhausted));
    }
    Ok(())
}

struct TransactionSamples(AtomicUsize);
impl wdrr_scheduler_postgres::TransactionRetryJitter for TransactionSamples {
    fn next_jitter(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst);
        u64::MAX
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn configured_start_retry_authorizes_one_handler_and_exhaustion_authorizes_none()
-> Result<(), Box<dyn std::error::Error>> {
    for exhausted in [false, true] {
        let fixture = PostgresFixture::start().await?;
        let claim = seed_and_claim(&fixture).await?;
        let failures = if exhausted { 10 } else { 1 };
        sqlx::raw_sql(&format!("CREATE SEQUENCE runtime_start_retry_calls; CREATE FUNCTION runtime_start_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('runtime_start_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$; CREATE TRIGGER runtime_start_retry_fault BEFORE UPDATE OF next_allowed_at ON scheduler_user_rates FOR EACH ROW EXECUTE FUNCTION runtime_start_retry_fault()"))
            .execute(&fixture.pool).await?;
        let samples = Arc::new(TransactionSamples(AtomicUsize::new(0)));
        let start = PostgresAttemptStartRepository::with_transaction_retry(
            fixture.pool.clone(),
            wdrr_scheduler_postgres::TransactionRetryPolicy {
                max_attempts: NonZeroU16::new(3).unwrap(),
                backoff: wdrr_scheduler_core::RetryBackoff::new(
                    Duration::from_micros(1),
                    Duration::from_micros(1),
                )?,
                jitter: samples.clone(),
            },
        );
        let handler = handler(&fixture, HandlerOutcome::Succeeded, false);
        let result = run_with_start(
            &fixture,
            &claim,
            &handler,
            RetryPolicy::new(2)?,
            &Decisions,
            &start,
        )
        .await;
        if exhausted {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast_ref::<wdrr_scheduler_runtime::ClaimExecutionError>(),
                Some(&wdrr_scheduler_runtime::ClaimExecutionError::Start(
                    wdrr_scheduler_core::AttemptStartError::Unavailable
                ))
            );
        } else {
            assert!(matches!(
                result?,
                ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
            ));
        }
        assert_eq!(
            handler.calls.load(Ordering::SeqCst),
            usize::from(!exhausted)
        );
        assert_eq!(
            samples.0.load(Ordering::SeqCst),
            if exhausted { 2 } else { 1 }
        );
        let state: (String, i32, bool, i32, i32, Option<i64>, i64, i64) = sqlx::query_as("SELECT j.state, j.previous_attempts, j.lease_token IS NOT NULL, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, (SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'").fetch_one(&fixture.pool).await?;
        assert_eq!(
            state,
            if exhausted {
                ("leased".into(), 0, true, 1, 1, Some(1), 2, 0)
            } else {
                ("succeeded".into(), 1, false, 0, 0, Some(2), 1, 1)
            }
        );
        let slots: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM scheduler_user_rates WHERE next_allowed_at IS NOT NULL",
        )
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!(slots, i64::from(!exhausted));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn configured_completion_retries_preserve_one_handler_result_even_on_exhaustion()
-> Result<(), Box<dyn std::error::Error>> {
    for action in ["success", "failure", "cancel", "exhausted"] {
        let fixture = PostgresFixture::start().await?;
        let claim = seed_and_claim(&fixture).await?;
        let failures = if action == "exhausted" { 10 } else { 1 };
        sqlx::raw_sql(&format!("CREATE SEQUENCE runtime_outcome_retry_calls; CREATE FUNCTION runtime_outcome_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('runtime_outcome_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$; CREATE TRIGGER runtime_outcome_retry_fault BEFORE INSERT ON scheduler_outbox FOR EACH ROW EXECUTE FUNCTION runtime_outcome_retry_fault()"))
            .execute(&fixture.pool).await?;
        let samples = Arc::new(TransactionSamples(AtomicUsize::new(0)));
        let completion = PostgresSuccessCompletionRepository::with_transaction_retry(
            fixture.pool.clone(),
            wdrr_scheduler_postgres::TransactionRetryPolicy {
                max_attempts: NonZeroU16::new(3).unwrap(),
                backoff: wdrr_scheduler_core::RetryBackoff::new(
                    Duration::from_micros(1),
                    Duration::from_micros(1),
                )?,
                jitter: samples.clone(),
            },
        );
        let outcome = if matches!(action, "failure" | "cancel") {
            HandlerOutcome::TerminalFailure {
                code: ErrorCode::new("reported-failure")?,
            }
        } else {
            HandlerOutcome::Succeeded
        };
        let mut handler = handler(&fixture, outcome, false);
        handler.cancel_during_call = action == "cancel";
        let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
        let decline = PostgresDeclineRepository::new(fixture.pool.clone());
        let retry = PostgresRetryRepository::new(fixture.pool.clone());
        let worker = ClaimWorker {
            start: &start,
            decline: &decline,
            success: &completion,
            failure: &completion,
            retry: &retry,
            cancellation: &completion,
            handler: &handler,
            decisions: &Decisions,
            timing: timing(),
            retry_policy: RetryPolicy::new(2)?,
            outbox_limits: OutboxLimits::new(1024)?,
        };
        let result = worker.execute(&claim).await;
        match action {
            "success" => assert!(matches!(
                result?,
                ClaimExecutionOutcome::Succeeded(SuccessCompletionOutcome::Completed { .. })
            )),
            "failure" => assert!(matches!(
                result?,
                ClaimExecutionOutcome::Failed(
                    wdrr_scheduler_core::FailureCompletionOutcome::Completed { .. }
                )
            )),
            "cancel" => assert!(matches!(
                result?,
                ClaimExecutionOutcome::Cancelled(StartedCancellationOutcome::Cancelled { .. })
            )),
            "exhausted" => assert_eq!(
                result,
                Err(wdrr_scheduler_runtime::ClaimExecutionError::Success(
                    wdrr_scheduler_core::SuccessCompletionError::Unavailable
                ))
            ),
            _ => unreachable!(),
        }
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            samples.0.load(Ordering::SeqCst),
            if action == "exhausted" { 2 } else { 1 }
        );
        let state: (String, i32, bool, i32, i32, Option<i64>, i64, i64) = sqlx::query_as("SELECT j.state, j.previous_attempts, j.lease_token IS NOT NULL, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, (SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'").fetch_one(&fixture.pool).await?;
        let expected_state = match action {
            "success" => "succeeded",
            "failure" => "failed",
            "cancel" => "cancelled",
            "exhausted" => "leased",
            _ => unreachable!(),
        };
        assert_eq!(
            state,
            if action == "exhausted" {
                (expected_state.into(), 1, true, 1, 0, Some(1), 2, 0)
            } else {
                (expected_state.into(), 1, false, 0, 0, Some(2), 1, 1)
            }
        );
        if action != "exhausted" {
            let body: Vec<u8> = sqlx::query_scalar("SELECT body FROM scheduler_outbox")
                .fetch_one(&fixture.pool)
                .await?;
            assert_eq!(
                body,
                vec![match action {
                    "success" => 1,
                    "failure" => 2,
                    "cancel" => 3,
                    _ => unreachable!(),
                }]
            );
        }
    }
    Ok(())
}

struct CountedRetryDecisions(AtomicUsize);
impl WorkerDecisions for CountedRetryDecisions {
    fn success_event(&self, attempt: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        Decisions.success_event(attempt)
    }
    fn failure_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Decisions.failure_event(attempt, code)
    }
    fn cancellation_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Decisions.cancellation_event(attempt, code)
    }
    fn retry_delay(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<Duration, ErrorCode> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Decisions.retry_delay(attempt, code)
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn configured_live_retry_repeats_no_handler_or_application_delay_selection()
-> Result<(), Box<dyn std::error::Error>> {
    for exhausted in [false, true] {
        let fixture = PostgresFixture::start().await?;
        let claim = seed_and_claim(&fixture).await?;
        let failures = if exhausted { 10 } else { 1 };
        sqlx::raw_sql(&format!("CREATE SEQUENCE runtime_live_retry_calls; CREATE FUNCTION runtime_live_retry_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('runtime_live_retry_calls') <= {failures} THEN RAISE EXCEPTION 'synthetic private detail' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$; CREATE TRIGGER runtime_live_retry_fault BEFORE INSERT ON scheduler_audit FOR EACH ROW EXECUTE FUNCTION runtime_live_retry_fault()"))
            .execute(&fixture.pool).await?;
        let samples = Arc::new(TransactionSamples(AtomicUsize::new(0)));
        let retry = PostgresRetryRepository::with_transaction_retry(
            fixture.pool.clone(),
            wdrr_scheduler_postgres::TransactionRetryPolicy {
                max_attempts: NonZeroU16::new(3).unwrap(),
                backoff: wdrr_scheduler_core::RetryBackoff::new(
                    Duration::from_micros(1),
                    Duration::from_micros(1),
                )?,
                jitter: samples.clone(),
            },
        );
        let handler = handler(
            &fixture,
            HandlerOutcome::Retryable {
                code: ErrorCode::new("reported-retryable")?,
            },
            false,
        );
        let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
        let decline = PostgresDeclineRepository::new(fixture.pool.clone());
        let completion = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
        let decisions = CountedRetryDecisions(AtomicUsize::new(0));
        let worker = ClaimWorker {
            start: &start,
            decline: &decline,
            success: &completion,
            failure: &completion,
            retry: &retry,
            cancellation: &completion,
            handler: &handler,
            decisions: &decisions,
            timing: timing(),
            retry_policy: RetryPolicy::new(2)?,
            outbox_limits: OutboxLimits::new(1024)?,
        };
        let result = worker.execute(&claim).await;
        if exhausted {
            assert_eq!(
                result,
                Err(wdrr_scheduler_runtime::ClaimExecutionError::Retry(
                    wdrr_scheduler_core::RetryError::Unavailable
                ))
            );
        } else {
            assert_eq!(
                result?,
                ClaimExecutionOutcome::Retried(wdrr_scheduler_core::RetryOutcome::Scheduled)
            );
        }
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        assert_eq!(decisions.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            samples.0.load(Ordering::SeqCst),
            if exhausted { 2 } else { 1 }
        );
        let state: (String, i32, bool, i32, i32, Option<i64>, i64, i64, i64) = sqlx::query_as("SELECT j.state, j.previous_attempts, j.lease_token IS NOT NULL, p.in_flight, p.unstarted, q.head_sequence, q.pending_count, (SELECT count(*) FROM scheduler_outbox), (SELECT count(*) FROM scheduler_audit WHERE action = 'worker_retry') FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = 'job-1'").fetch_one(&fixture.pool).await?;
        assert_eq!(
            state,
            if exhausted {
                ("leased".into(), 1, true, 1, 0, Some(1), 2, 0, 0)
            } else {
                ("retry_wait".into(), 1, false, 0, 0, Some(1), 2, 0, 1)
            }
        );
        let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(pending, 2);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn out_of_range_rate_slot_never_authorizes_the_handler()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    let claim = seed_and_claim(&fixture).await?;
    sqlx::query("UPDATE scheduler_partitions SET provider_start_interval_us = 300000000000000000")
        .execute(&fixture.pool)
        .await?;
    let handler = handler(&fixture, HandlerOutcome::Succeeded, false);
    let error = run(&fixture, &claim, &handler).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<wdrr_scheduler_runtime::ClaimExecutionError>(),
        Some(&wdrr_scheduler_runtime::ClaimExecutionError::Start(
            wdrr_scheduler_core::AttemptStartError::RateSlotOutOfRange
        ))
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
    Ok(())
}
