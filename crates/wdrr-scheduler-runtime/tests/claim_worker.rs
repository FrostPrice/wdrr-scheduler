#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;

use std::{
    num::NonZeroU16,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime},
};

use postgres::PostgresFixture;
use sqlx::PgPool;
use wdrr_scheduler_core::{
    AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, AttemptStartOutcome,
    AttemptStartRepository, CancellationCommand, CancellationOutcome, CancellationRepository,
    ClaimOutcome, ClaimRepository, ClaimedJob, CompletionEvent, CoordinatorId,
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
    let mut candidate = None;
    for _ in 0..3 {
        if let RingPreparationOutcome::Candidate(head) = ring
            .prepare(&key(), &owner, fence, NonZeroU16::new(3).unwrap())
            .await?
        {
            candidate = Some(head);
            break;
        }
    }
    let candidate = candidate.expect("pending head must become candidate");
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing(),
    )?;
    let ClaimOutcome::Claimed(claim) = PostgresClaimRepository::new(fixture.pool.clone())
        .claim(
            &key(),
            &owner,
            fence,
            &candidate,
            &WorkerId::new("worker")?,
            &LeaseToken::new("lease-1")?,
            timing(),
            handoff,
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
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let decisions = Decisions;
    let worker = ClaimWorker {
        start: &start,
        decline: &decline,
        success: &success,
        failure: &failure,
        retry: &retry,
        cancellation: &failure,
        handler,
        decisions: &decisions,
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
