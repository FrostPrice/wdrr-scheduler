#[path = "../../wdrr-scheduler-postgres/tests/support/postgres.rs"]
mod postgres;

use std::{
    num::NonZeroU16,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use postgres::PostgresFixture;
use tokio::sync::watch;
use wdrr_scheduler_core::{
    AdmissionOutcome, AdmissionRepository, ApplicationReferenceId, CompletionEvent, CoordinatorId,
    EffectiveUserId, ErrorCode, EventType, ExecutionTiming, HandlerFuture, HandlerOutcome,
    HandoffLimits, JobCost, JobHandler, JobId, JobPayload, LeaseToken, NamespaceId, NewJob,
    OutboxLimits, PartitionKey, ProviderId, ProviderLimits, RetryPolicy, StartedAttempt,
    SuccessCompletionError, SuccessCompletionFuture, SuccessCompletionOutcome,
    SuccessCompletionRepository, TenantId, WorkerId,
};
use wdrr_scheduler_postgres::{
    PostgresAdmissionRepository, PostgresAttemptStartRepository, PostgresClaimRepository,
    PostgresCoordinatorRepository, PostgresDeclineRepository, PostgresFailureCompletionRepository,
    PostgresRetryRepository, PostgresRingPreparationRepository,
    PostgresSuccessCompletionRepository, migrate_postgres,
};
use wdrr_scheduler_runtime::{
    ClaimWorker, LeaseTokenSource, PartitionDispatch, PartitionRunError, PartitionRunSettings,
    PartitionRunner, WorkerDecisions,
};

fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}

struct Tokens(AtomicUsize);
impl LeaseTokenSource for Tokens {
    fn next_token(&self) -> LeaseToken {
        LeaseToken::new(format!("lease-{}", self.0.fetch_add(1, Ordering::SeqCst))).unwrap()
    }
}

struct Handler {
    active: AtomicBool,
    calls: AtomicUsize,
    stop: watch::Sender<bool>,
}
impl JobHandler for Handler {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            assert!(!self.active.swap(true, Ordering::SeqCst));
            let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.active.store(false, Ordering::SeqCst);
            if calls == 2 {
                self.stop.send(true).unwrap();
            }
            HandlerOutcome::Succeeded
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
        unreachable!()
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        unreachable!()
    }
}

#[test]
fn settings_reject_zero_delay_and_timeout() {
    let one = Duration::from_millis(1);
    let visits = NonZeroU16::new(1).unwrap();
    assert_eq!(
        PartitionRunSettings::new(Duration::ZERO, one, one, visits),
        Err(PartitionRunError::InvalidTiming)
    );
    assert_eq!(
        PartitionRunSettings::new(one, Duration::ZERO, one, visits),
        Err(PartitionRunError::InvalidTiming)
    );
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn runner_resumes_bounded_visits_and_finishes_two_jobs_sequentially()
-> Result<(), Box<dyn std::error::Error>> {
    run_runner_case(RunnerCase::Sequential).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn runner_wake_advice_preserves_fifo_after_a_future_retry_head()
-> Result<(), Box<dyn std::error::Error>> {
    run_runner_case(RunnerCase::WakeHints).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn runner_continues_past_a_blocked_user_with_a_conflicting_initial_policy()
-> Result<(), Box<dyn std::error::Error>> {
    run_runner_case(RunnerCase::BlockedUser).await
}

enum RunnerCase {
    Sequential,
    WakeHints,
    BlockedUser,
}

struct ObservedWakeHints {
    inner: wdrr_scheduler_postgres::PostgresInspectionRepository,
    reads: AtomicUsize,
    timed_reads: AtomicUsize,
    observed: tokio::sync::Notify,
}
impl wdrr_scheduler_core::PartitionWakeInspectionRepository for ObservedWakeHints {
    fn partition_wake_hint<'a>(
        &'a self,
        key: &'a PartitionKey,
        limit: wdrr_scheduler_core::EligibilityLimit,
    ) -> wdrr_scheduler_core::InspectionFuture<'a, Option<wdrr_scheduler_core::PartitionWakeHint>>
    {
        Box::pin(async move {
            let result = self.inner.partition_wake_hint(key, limit).await;
            if matches!(&result, Ok(Some(hint)) if hint.complete
                && hint.next_timed_opportunity_at.is_some_and(|at| at > hint.observed_at))
            {
                self.timed_reads.fetch_add(1, Ordering::SeqCst);
            }
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.observed.notify_one();
            result
        })
    }
}

async fn run_runner_case(case: RunnerCase) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 2, 2, 16, 10, 10, 1, 1, 1)").execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    let blocked = matches!(case, RunnerCase::BlockedUser);
    if blocked {
        // Simulate another provider creating the shared row after readiness
        // was read, just as preparation persists the first funded visit.
        sqlx::raw_sql(
            "UPDATE scheduler_partitions SET user_rate_scope='namespace';
             CREATE FUNCTION lose_slot() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               INSERT INTO scheduler_user_rates
                 (scope,namespace,tenant,provider,effective_user,start_interval_us,next_allowed_at)
               VALUES ('namespace','sample','','','blocked',2,clock_timestamp()+interval '1 hour');
               RETURN NEW;
             END $$;
             CREATE TRIGGER lose_slot AFTER UPDATE OF visit_funded ON scheduler_user_queues
               FOR EACH ROW WHEN (NEW.effective_user='blocked' AND NEW.visit_funded)
               EXECUTE FUNCTION lose_slot();",
        )
        .execute(&fixture.pool)
        .await?;
    }
    for number in (if blocked { 0 } else { 1 })..=2 {
        let job = NewJob {
            id: JobId::new(format!("job-{number}"))?,
            partition: key(),
            effective_user: EffectiveUserId::new(if number == 0 { "blocked" } else { "user" })?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(format!("request-{number}"))?,
            cost: JobCost::new(2)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        };
        assert_eq!(admission.admit(&job).await?, AdmissionOutcome::Accepted);
    }
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claim = PostgresClaimRepository::new(fixture.pool.clone());
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let worker_id = WorkerId::new("worker")?;
    let tokens = Tokens(AtomicUsize::new(0));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handler = Handler {
        active: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        stop: stop_tx,
    };
    let timing = ExecutionTiming::new(
        Duration::from_millis(20),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing,
    )?;
    let decisions = Decisions;
    let runner = PartitionRunner {
        dispatch: PartitionDispatch {
            coordinator: &coordinator,
            ring: &ring,
            claim: &claim,
            partition: &partition,
            owner: &owner,
            coordinator_lease: Duration::from_secs(30),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff,
        },
        worker: ClaimWorker {
            start: &start,
            decline: &decline,
            success: &success,
            failure: &failure,
            retry: &retry,
            cancellation: &failure,
            handler: &handler,
            decisions: &decisions,
            timing,
            retry_policy: RetryPolicy::new(2)?,
            outbox_limits: OutboxLimits::new(1024)?,
        },
        worker_id: &worker_id,
        tokens: &tokens,
        settings: PartitionRunSettings::new(
            Duration::from_secs(2),
            Duration::from_millis(1),
            Duration::from_millis(1),
            NonZeroU16::new(3).unwrap(),
        )?,
    };
    if matches!(case, RunnerCase::WakeHints) {
        // A real future retry blocks its FIFO successor; advice cannot promote it.
        sqlx::query("UPDATE scheduler_jobs SET state='retry_wait',previous_attempts=1,ready_at=clock_timestamp()+interval '10 minutes' WHERE job_id='job-1'").execute(&fixture.pool).await?;
        let source = ObservedWakeHints {
            inner: wdrr_scheduler_postgres::PostgresInspectionRepository::new(fixture.pool.clone()),
            reads: AtomicUsize::new(0),
            timed_reads: AtomicUsize::new(0),
            observed: tokio::sync::Notify::new(),
        };
        let hints = wdrr_scheduler_runtime::PartitionWakeHints::new(
            &source,
            wdrr_scheduler_core::EligibilityLimit::new(10)?,
            Duration::from_millis(200),
            Duration::from_millis(5),
        )?;
        let mut runner = runner;
        runner.settings = PartitionRunSettings::new(
            Duration::from_secs(2),
            Duration::from_secs(2),
            Duration::from_millis(1),
            NonZeroU16::new(3).unwrap(),
        )?;
        let run = runner.run_with_wake_hints(&mut stop_rx, &hints);
        tokio::pin!(run);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut run => panic!("runner returned before hint observation: {result:?}"),
                _ = source.observed.notified() => {},
            }
            assert!(source.timed_reads.load(Ordering::SeqCst) > 0);
            assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
            // Start a real retry delay after advice was observed, rather than
            // assuming setup and the first scan finish within that delay.
            sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()+interval '1 second' WHERE job_id='job-1'")
                .execute(&fixture.pool).await.unwrap();
            run.await
        })
        .await??;
        assert!(source.reads.load(Ordering::SeqCst) > 0);
    } else {
        tokio::time::timeout(Duration::from_secs(5), runner.run(&mut stop_rx)).await??;
    }
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    assert!(tokens.0.load(Ordering::SeqCst) >= 4);
    let completed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE state = 'succeeded'")
            .fetch_one(&fixture.pool)
            .await?;
    if blocked {
        let untouched: bool = sqlx::query_scalar(
            "SELECT state='pending' AND lease_token IS NULL AND previous_attempts=0 \
             AND deficit=2 AND NOT visit_funded FROM scheduler_jobs \
             JOIN scheduler_user_queues USING (namespace,tenant,provider,effective_user) \
             WHERE job_id='job-0'",
        )
        .fetch_one(&fixture.pool)
        .await?;
        assert!(untouched);
    }
    assert_eq!(completed, 2);
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 2);
    let reservations: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(reservations, (0, 0));
    Ok(())
}

struct StopOnToken {
    stop: watch::Sender<bool>,
    calls: AtomicUsize,
}

impl LeaseTokenSource for StopOnToken {
    fn next_token(&self) -> LeaseToken {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.stop.send(true).unwrap();
        LeaseToken::new("shutdown-lease").unwrap()
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn shutdown_after_claim_declines_without_starting_provider_call()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1, 1, 16, 10, 10, 1, 1, 1)")
        .execute(&fixture.pool).await?;
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    let job = NewJob {
        id: JobId::new("job-shutdown")?,
        partition: key(),
        effective_user: EffectiveUserId::new("user")?,
        original_user: None,
        application_reference: ApplicationReferenceId::new("request-shutdown")?,
        cost: JobCost::new(1)?,
        payload: JobPayload::Inline {
            version: NonZeroU16::new(1).unwrap(),
            bytes: vec![],
        },
        expires_at: SystemTime::now() + Duration::from_secs(3600),
    };
    assert_eq!(admission.admit(&job).await?, AdmissionOutcome::Accepted);

    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claim = PostgresClaimRepository::new(fixture.pool.clone());
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let completion = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let worker_id = WorkerId::new("worker")?;
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let tokens = StopOnToken {
        stop: stop_tx.clone(),
        calls: AtomicUsize::new(0),
    };
    let handler = Handler {
        active: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        stop: stop_tx,
    };
    let timing = ExecutionTiming::new(
        Duration::from_millis(20),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 1)?,
        timing,
    )?;
    let decisions = Decisions;
    let runner = PartitionRunner {
        dispatch: PartitionDispatch {
            coordinator: &coordinator,
            ring: &ring,
            claim: &claim,
            partition: &partition,
            owner: &owner,
            coordinator_lease: Duration::from_secs(30),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff,
        },
        worker: ClaimWorker {
            start: &start,
            decline: &decline,
            success: &completion,
            failure: &failure,
            retry: &retry,
            cancellation: &failure,
            handler: &handler,
            decisions: &decisions,
            timing,
            retry_policy: RetryPolicy::new(2)?,
            outbox_limits: OutboxLimits::new(1024)?,
        },
        worker_id: &worker_id,
        tokens: &tokens,
        settings: PartitionRunSettings::new(
            Duration::from_secs(2),
            Duration::from_millis(1),
            Duration::from_millis(1),
            NonZeroU16::new(3).unwrap(),
        )?,
    };
    tokio::time::timeout(Duration::from_secs(5), runner.run(&mut stop_rx)).await??;
    assert_eq!(tokens.calls.load(Ordering::SeqCst), 1);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
    let job_state: (String, Option<String>, bool) =
        sqlx::query_as("SELECT state, lease_token, attempt_started_at IS NULL FROM scheduler_jobs WHERE job_id = 'job-shutdown'")
            .fetch_one(&fixture.pool).await?;
    assert_eq!(job_state, ("pending".into(), None, true));
    let reservations: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(reservations, (0, 0));
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 0);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PoolCase {
    Normal,
    Unavailable,
    OversizedEvent,
}

struct PoolHandler {
    case: PoolCase,
    release: tokio::sync::Semaphore,
    failed_attempt: Mutex<Option<StartedAttempt>>,
    pool: sqlx::PgPool,
    barrier: tokio::sync::Barrier,
    calls: AtomicUsize,
    stop: watch::Sender<bool>,
}

impl JobHandler for PoolHandler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let job = &attempt.claim().job;
            assert_eq!(attempt.attempt_number().get(), 1);
            // Check durable authority at actual handler entry, not merely the
            // order in which this test happens to observe completed futures.
            let (earlier, head_matches, in_flight, unstarted): (i64, bool, i32, i32) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM scheduler_jobs predecessor WHERE predecessor.namespace = j.namespace AND predecessor.tenant = j.tenant AND predecessor.provider = j.provider AND predecessor.effective_user = j.effective_user AND predecessor.user_sequence < j.user_sequence AND predecessor.state NOT IN ('succeeded', 'failed', 'cancelled', 'expired')), q.head_sequence = j.user_sequence, p.in_flight, p.unstarted FROM scheduler_jobs j JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user) JOIN scheduler_partitions p USING (namespace, tenant, provider) WHERE j.job_id = $1"
            ).bind(job.id.as_str()).fetch_one(&self.pool).await.unwrap();
            assert_eq!(earlier, 0, "a successor overtook its predecessor");
            assert!(head_matches);
            assert!((1..=2).contains(&in_flight));
            assert!((0..=1).contains(&unstarted));
            // Each wave requires two started handlers. With four lanes and
            // only two permits, spare lanes must wait without extra leases.
            if self.case == PoolCase::Unavailable && job.id.as_str() == "job-4" {
                // The unaffected FIFO must keep advancing past job-2.
                self.stop.send(true).unwrap();
                return HandlerOutcome::Succeeded;
            }
            self.barrier.wait().await;
            if self.case != PoolCase::Normal {
                if job.id.as_str() == "job-1" {
                    *self.failed_attempt.lock().unwrap() = Some(attempt.clone());
                } else {
                    self.release.acquire().await.unwrap().forget();
                }
            }
            if calls >= 5 {
                self.stop.send(true).unwrap();
            }
            HandlerOutcome::Succeeded
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pool_preserves_fifo_and_capacity_across_worker_waves_and_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::Normal, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pool_continues_after_unavailable_completion_and_preserves_replay()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::Unavailable, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn hint_enabled_pool_preserves_fifo_capacity_and_worker_waves()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::Normal, true).await
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn hint_enabled_pool_continues_after_unavailable_completion()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::Unavailable, true).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pool_drains_sibling_after_permanent_completion_error()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::OversizedEvent, false).await
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn hint_enabled_pool_drains_sibling_after_permanent_completion_error()
-> Result<(), Box<dyn std::error::Error>> {
    run_pool_case(PoolCase::OversizedEvent, true).await
}

struct CompletionProbe<'a> {
    repository: &'a PostgresSuccessCompletionRepository,
    oversized: bool,
    failed: tokio::sync::Notify,
    completed: tokio::sync::Notify,
}

impl SuccessCompletionRepository for CompletionProbe<'_> {
    fn complete_success<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        event: &'a CompletionEvent,
        limits: OutboxLimits,
    ) -> SuccessCompletionFuture<'a> {
        Box::pin(async move {
            let oversized;
            let event = if self.oversized && attempt.claim().job.id.as_str() == "job-1" {
                oversized = CompletionEvent {
                    body: vec![0; 1025],
                    event_type: event.event_type.clone(),
                    payload_version: event.payload_version,
                };
                &oversized
            } else {
                event
            };
            let result = self
                .repository
                .complete_success(attempt, event, limits)
                .await;
            if result.is_err() {
                self.failed.notify_one();
            } else {
                self.completed.notify_one();
            }
            result
        })
    }
}

async fn run_pool_case(case: PoolCase, use_hints: bool) -> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 2, 2, 16, 10, 10, 1, 2, 2)").execute(&fixture.pool).await?;
    if case == PoolCase::Unavailable {
        sqlx::raw_sql("CREATE FUNCTION reject_pool_completion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic completion failure'; END $$; CREATE TRIGGER reject_pool_completion BEFORE INSERT ON scheduler_outbox FOR EACH ROW WHEN (NEW.job_id = 'job-1') EXECUTE FUNCTION reject_pool_completion()")
            .execute(&fixture.pool).await?;
    }
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for number in 1..=6 {
        let job = NewJob {
            id: JobId::new(format!("job-{number}"))?,
            partition: key(),
            effective_user: EffectiveUserId::new(format!("user-{}", number % 2))?,
            original_user: None,
            application_reference: ApplicationReferenceId::new(format!("request-{number}"))?,
            cost: JobCost::new(2)?,
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        };
        assert_eq!(admission.admit(&job).await?, AdmissionOutcome::Accepted);
    }
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claim = PostgresClaimRepository::new(fixture.pool.clone());
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let worker_ids = (1..=4)
        .map(|number| WorkerId::new(format!("worker-{number}")))
        .collect::<Result<Vec<_>, _>>()?;
    let tokens = Tokens(AtomicUsize::new(0));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handler = PoolHandler {
        case,
        release: tokio::sync::Semaphore::new(0),
        failed_attempt: Mutex::new(None),
        pool: fixture.pool.clone(),
        barrier: tokio::sync::Barrier::new(2),
        calls: AtomicUsize::new(0),
        stop: stop_tx,
    };
    let timing = ExecutionTiming::new(
        Duration::from_secs(5),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
    let decisions = Decisions;
    let completion_probe = CompletionProbe {
        repository: &success,
        oversized: case == PoolCase::OversizedEvent,
        failed: tokio::sync::Notify::new(),
        completed: tokio::sync::Notify::new(),
    };
    let lane = |worker_id| PartitionRunner {
        dispatch: PartitionDispatch {
            coordinator: &coordinator,
            ring: &ring,
            claim: &claim,
            partition: &partition,
            owner: &owner,
            coordinator_lease: Duration::from_secs(30),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff,
        },
        worker: ClaimWorker {
            start: &start,
            decline: &decline,
            success: &completion_probe,
            failure: &failure,
            retry: &retry,
            cancellation: &failure,
            handler: &handler,
            decisions: &decisions,
            timing,
            retry_policy: RetryPolicy::new(2).unwrap(),
            outbox_limits: OutboxLimits::new(1024).unwrap(),
        },
        worker_id,
        tokens: &tokens,
        settings: PartitionRunSettings::new(
            Duration::from_secs(2),
            Duration::from_millis(if use_hints { 500 } else { 1 }),
            Duration::from_millis(1),
            NonZeroU16::new(3).unwrap(),
        )
        .unwrap(),
    };
    assert!(matches!(
        wdrr_scheduler_runtime::PartitionPool::new(vec![
            lane(&worker_ids[0]),
            lane(&worker_ids[0])
        ]),
        Err(wdrr_scheduler_runtime::PartitionPoolError::DuplicateWorker)
    ));
    let pool = wdrr_scheduler_runtime::PartitionPool::new(worker_ids.iter().map(lane).collect())?;
    let source = ObservedWakeHints {
        inner: wdrr_scheduler_postgres::PostgresInspectionRepository::new(fixture.pool.clone()),
        reads: AtomicUsize::new(0),
        timed_reads: AtomicUsize::new(0),
        observed: tokio::sync::Notify::new(),
    };
    let hints = wdrr_scheduler_runtime::PartitionWakeHints::new(
        &source,
        wdrr_scheduler_core::EligibilityLimit::new(10)?,
        Duration::from_millis(100),
        Duration::from_millis(1),
    )?;
    if use_hints {
        sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()+interval '10 minutes'")
            .execute(&fixture.pool)
            .await?;
    }
    let run = async {
        if use_hints {
            pool.run_with_wake_hints(&mut stop_rx, &hints).await
        } else {
            pool.run(&mut stop_rx).await
        }
    };
    tokio::pin!(run);
    if use_hints {
        // Establish the hinted path before allowing work. A short fixed delay
        // could elapse during setup/scanning and let the pool finish without
        // ever having a reason to read advice. This is fixture synchronization,
        // not an application readiness mutation API or a latency assertion.
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut run => panic!("pool returned before hint observation: {result:?}"),
                _ = source.observed.notified() => {},
            }
            assert!(source.timed_reads.load(Ordering::SeqCst) > 0);
            assert_eq!(handler.calls.load(Ordering::SeqCst), 0);
            sqlx::query("UPDATE scheduler_jobs SET ready_at=clock_timestamp()")
                .execute(&fixture.pool)
                .await
                .unwrap();
        })
        .await?;
    }
    if case != PoolCase::Normal {
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut run => panic!("pool returned before sibling drain: {result:?}"),
                _ = completion_probe.failed.notified() => {},
            }
            // Poll the supervisor after it observes the real repository error.
            // It must stay pending while the other started handler is blocked.
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(run.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
            let before: (i64, i32, i32) = sqlx::query_as(
                "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions",
            )
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
            assert_eq!(before, (6, 2, 0));
            let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
            assert_eq!(events, 0);
            handler.release.add_permits(1);
            if case == PoolCase::Unavailable {
                run.await.unwrap();
                return;
            }
            let error = run.await.unwrap_err();
            assert!(matches!(
                error,
                wdrr_scheduler_runtime::PartitionPoolError::Lane {
                    error: PartitionRunError::Worker(
                        wdrr_scheduler_runtime::ClaimExecutionError::Success(
                            SuccessCompletionError::BodyTooLarge
                        )
                    ),
                    ..
                }
            ));
        })
        .await?;
        let progressed = case == PoolCase::Unavailable;
        let calls = if progressed { 3 } else { 2 };
        assert_eq!(handler.calls.load(Ordering::SeqCst), calls);
        let after: (i64, i32, i32) =
            sqlx::query_as("SELECT pending_count, in_flight, unstarted FROM scheduler_partitions")
                .fetch_one(&fixture.pool)
                .await?;
        assert_eq!(after, (if progressed { 4 } else { 5 }, 1, 0));
        let jobs: Vec<(String, String, i32, bool)> = sqlx::query_as(
            "SELECT job_id, state, previous_attempts, lease_token IS NOT NULL FROM scheduler_jobs ORDER BY job_id"
        ).fetch_all(&fixture.pool).await?;
        assert_eq!(
            jobs,
            vec![
                ("job-1".into(), "leased".into(), 1, true),
                ("job-2".into(), "succeeded".into(), 1, false),
                ("job-3".into(), "pending".into(), 0, false),
                if progressed {
                    ("job-4".into(), "succeeded".into(), 1, false)
                } else {
                    ("job-4".into(), "pending".into(), 0, false)
                },
                ("job-5".into(), "pending".into(), 0, false),
                ("job-6".into(), "pending".into(), 0, false),
            ]
        );
        if progressed {
            sqlx::query("DROP TRIGGER reject_pool_completion ON scheduler_outbox")
                .execute(&fixture.pool)
                .await?;
        }
        let attempt = handler.failed_attempt.lock().unwrap().take().unwrap();
        let event = Decisions.success_event(&attempt).unwrap();
        let receipt = success
            .complete_success(&attempt, &event, OutboxLimits::new(1024)?)
            .await?;
        let replay = success
            .complete_success(&attempt, &event, OutboxLimits::new(1024)?)
            .await?;
        match (receipt, replay) {
            (
                SuccessCompletionOutcome::Completed {
                    delivery_id,
                    transition_version,
                },
                SuccessCompletionOutcome::AlreadyCompleted {
                    delivery_id: replay_id,
                    transition_version: replay_version,
                },
            ) => {
                assert_eq!(delivery_id, replay_id);
                assert_eq!(transition_version, replay_version);
            }
            other => panic!("unexpected completion replay: {other:?}"),
        }
        let final_counts: (i64, i32, i32) =
            sqlx::query_as("SELECT pending_count, in_flight, unstarted FROM scheduler_partitions")
                .fetch_one(&fixture.pool)
                .await?;
        assert_eq!(final_counts, (6 - calls as i64, 0, 0));
        let global: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(global, 6 - calls as i64);
        let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
            .fetch_one(&fixture.pool)
            .await?;
        assert_eq!(events, calls as i64);
        assert_eq!(handler.calls.load(Ordering::SeqCst), calls);
        if use_hints {
            assert!(source.reads.load(Ordering::SeqCst) > 0);
        }
        return Ok(());
    }
    if use_hints {
        tokio::time::timeout(Duration::from_secs(10), run.as_mut()).await??;
        assert!(source.reads.load(Ordering::SeqCst) > 0);
    } else {
        tokio::time::timeout(Duration::from_secs(10), run.as_mut()).await??;
    }
    assert_eq!(handler.calls.load(Ordering::SeqCst), 6);
    assert!(tokens.0.load(Ordering::SeqCst) >= 2);
    let completed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM scheduler_jobs WHERE state = 'succeeded'")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(completed, 6);
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 6);
    let reservations: (i32, i32) =
        sqlx::query_as("SELECT in_flight, unstarted FROM scheduler_partitions")
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(reservations, (0, 0));
    let queues: Vec<(i64, Option<i64>, i64)> = sqlx::query_as(
        "SELECT pending_count::bigint, head_sequence, deficit::bigint FROM scheduler_user_queues ORDER BY effective_user"
    ).fetch_all(&fixture.pool).await?;
    assert_eq!(queues, vec![(0, None, 0), (0, None, 0)]);
    let sequences: Vec<(String, i64)> = sqlx::query_as(
        "SELECT effective_user, user_sequence FROM scheduler_jobs ORDER BY effective_user, user_sequence"
    ).fetch_all(&fixture.pool).await?;
    assert_eq!(
        sequences,
        (0..2)
            .flat_map(|user| (1..=3).map(move |sequence| (format!("user-{user}"), sequence)))
            .collect::<Vec<_>>()
    );
    let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(pending, 0);
    Ok(())
}

struct IndependentHandler(AtomicUsize);
impl JobHandler for IndependentHandler {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async move {
            assert_eq!(attempt.claim().job.partition.provider.as_str(), "other");
            self.0.fetch_add(1, Ordering::SeqCst);
            HandlerOutcome::Succeeded
        })
    }
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn pool_progresses_another_partition_while_one_dispatch_waits_on_a_writer_lock()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = PostgresFixture::start().await?;
    migrate_postgres(&fixture.pool).await?;
    sqlx::query("INSERT INTO scheduler_capacity (max_pending) VALUES (10)")
        .execute(&fixture.pool)
        .await?;
    for provider in ["provider", "other"] {
        sqlx::query("INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight, user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost, max_deficit, max_inline_payload_bytes, max_pending, max_user_pending, provider_start_interval_us, max_in_flight, max_unstarted) VALUES ('sample', 'tenant', $1, 1, 'provider', 1, 1, 1, 2, 2, 16, 10, 10, 1, 2, 2)").bind(provider).execute(&fixture.pool).await?;
    }
    let other = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("other")?,
    );
    let admission = PostgresAdmissionRepository::new(fixture.pool.clone());
    for (number, partition) in [key(), other.clone()].into_iter().enumerate() {
        let job = NewJob {
            id: JobId::new(format!("isolation-{number}"))?,
            partition,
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
    let mut writer = fixture.pool.begin().await?;
    sqlx::query("SELECT 1 FROM scheduler_partitions WHERE provider = 'provider' FOR UPDATE")
        .fetch_one(&mut *writer)
        .await?;
    let coordinator = PostgresCoordinatorRepository::new(fixture.pool.clone());
    let ring = PostgresRingPreparationRepository::new(fixture.pool.clone());
    let claim = PostgresClaimRepository::new(fixture.pool.clone());
    let start = PostgresAttemptStartRepository::new(fixture.pool.clone());
    let decline = PostgresDeclineRepository::new(fixture.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(fixture.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(fixture.pool.clone());
    let retry = PostgresRetryRepository::new(fixture.pool.clone());
    let partition = key();
    let owner = CoordinatorId::new("coordinator")?;
    let worker_ids = (1..=4)
        .map(|number| WorkerId::new(format!("worker-{number}")))
        .collect::<Result<Vec<_>, _>>()?;
    let tokens = Tokens(AtomicUsize::new(0));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handler = IndependentHandler(AtomicUsize::new(0));
    let timing = ExecutionTiming::new(
        Duration::from_secs(5),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1), 2)?,
        timing,
    )?;
    let decisions = Decisions;
    let completion_probe = CompletionProbe {
        repository: &success,
        oversized: false,
        failed: tokio::sync::Notify::new(),
        completed: tokio::sync::Notify::new(),
    };
    let lane = |worker_id, partition| PartitionRunner {
        dispatch: PartitionDispatch {
            coordinator: &coordinator,
            ring: &ring,
            claim: &claim,
            partition,
            owner: &owner,
            coordinator_lease: Duration::from_secs(30),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff,
        },
        worker: ClaimWorker {
            start: &start,
            decline: &decline,
            success: &completion_probe,
            failure: &failure,
            retry: &retry,
            cancellation: &failure,
            handler: &handler,
            decisions: &decisions,
            timing,
            retry_policy: RetryPolicy::new(2).unwrap(),
            outbox_limits: OutboxLimits::new(1024).unwrap(),
        },
        worker_id,
        tokens: &tokens,
        settings: PartitionRunSettings::new(
            Duration::from_secs(10),
            Duration::from_millis(1),
            Duration::from_millis(1),
            NonZeroU16::new(3).unwrap(),
        )
        .unwrap(),
    };

    let pool = wdrr_scheduler_runtime::PartitionPool::new(vec![
        lane(&worker_ids[0], &partition),
        lane(&worker_ids[1], &other),
    ])?;
    let run = pool.run(&mut stop_rx);
    tokio::pin!(run);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = &mut run => panic!("pool returned while writer held: {result:?}"),
            _ = async {
                completion_probe.completed.notified().await;
                loop {
                    let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'SELECT coordinator_owner%'")
                        .fetch_one(&fixture.pool).await.unwrap();
                    if waiting > 0 { break; }
                    tokio::task::yield_now().await;
                }
                let states: Vec<(String, String, i32)> = sqlx::query_as("SELECT job_id, state, previous_attempts FROM scheduler_jobs ORDER BY job_id")
                    .fetch_all(&fixture.pool).await.unwrap();
                assert_eq!(states, vec![("isolation-0".into(), "pending".into(), 0), ("isolation-1".into(), "succeeded".into(), 1)]);
            } => {},
        }
    }).await?;
    // The second partition has committed while the first dispatch remains
    // blocked. Stop before releasing the writer so a returned claim declines.
    stop_tx.send(true)?;
    writer.rollback().await?;
    tokio::time::timeout(Duration::from_secs(5), run).await??;
    assert_eq!(handler.0.load(Ordering::SeqCst), 1);
    let states: Vec<(String, String, i32, bool)> = sqlx::query_as("SELECT job_id, state, previous_attempts, lease_token IS NOT NULL FROM scheduler_jobs ORDER BY job_id")
        .fetch_all(&fixture.pool).await?;
    assert_eq!(
        states,
        vec![
            ("isolation-0".into(), "pending".into(), 0, false),
            ("isolation-1".into(), "succeeded".into(), 1, false)
        ]
    );
    let counts: Vec<(i64, i32, i32)> = sqlx::query_as(
        "SELECT pending_count, in_flight, unstarted FROM scheduler_partitions ORDER BY provider",
    )
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(counts, vec![(0, 0, 0), (1, 0, 0)]);
    let pending: i64 = sqlx::query_scalar("SELECT pending_count FROM scheduler_capacity")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(pending, 1);
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduler_outbox")
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(events, 1);
    Ok(())
}
