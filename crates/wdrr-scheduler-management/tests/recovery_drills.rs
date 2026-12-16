//! Disposable-fixture operational drills. SQL updates below inject faults only;
//! application recovery uses supported adapters, runners, and metrics reads.
mod support;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use std::{
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};
use tower::ServiceExt;
use wdrr_scheduler_core::*;
use wdrr_scheduler_management::*;
use wdrr_scheduler_postgres::*;
use wdrr_scheduler_runtime::*;
fn key() -> PartitionKey {
    PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    )
}
struct MetricsPolicy;
impl MetricsAuthorizer for MetricsPolicy {
    fn authorize_metrics<'a>(&'a self, _: &'a str) -> AuthorizationFuture<'a> {
        Box::pin(async { Ok(ActorId::new("drill-reader").unwrap()) })
    }
}
fn router(pool: &sqlx::PgPool, counters: Arc<RecoveryMetrics>) -> Router {
    operational_metrics_router(
        Arc::new(MetricsPolicy),
        Arc::new(PostgresInspectionRepository::new(pool.clone())),
        MetricsSettings::new(
            vec![MetricsPartition {
                label: "provider_a".into(),
                partition: key(),
            }],
            EligibilityLimit::new(10).unwrap(),
            OutboxHealthLimit::new(10).unwrap(),
        )
        .unwrap(),
        counters,
    )
}
async fn scrape(app: &Router) -> String {
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header("authorization", "Bearer synthetic")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["cache-control"], "no-store");
    String::from_utf8(to_bytes(r.into_body(), 100000).await.unwrap().to_vec()).unwrap()
}
fn value(text: &str, name: &str) -> f64 {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("missing {name}"))
        .parse()
        .unwrap()
}
fn event() -> CompletionEvent {
    CompletionEvent {
        event_type: EventType::new("job.updated").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: vec![],
    }
}
struct ClaimContext {
    job: ClaimedJob,
    owner: CoordinatorId,
    fence: SchedulerFence,
    timing: ExecutionTiming,
    handoff: HandoffLimits,
}
async fn claim(pool: &sqlx::PgPool) -> Result<ClaimContext, Box<dyn std::error::Error>> {
    let timing = ExecutionTiming::new(
        Duration::from_millis(20),
        Duration::from_secs(3),
        Duration::from_secs(6),
    )?;
    let handoff = HandoffLimits::new(
        1,
        Duration::from_secs(2),
        Duration::from_millis(1),
        ProviderLimits::new(Duration::from_micros(1000), 2)?,
        timing,
    )?;
    let owner = CoordinatorId::new("coordinator-a")?;
    let coordinator = PostgresCoordinatorRepository::new(pool.clone());
    let fence = coordinator
        .acquire(&key(), &owner, Duration::from_secs(30))
        .await?
        .unwrap()
        .fence;
    let ring = PostgresRingPreparationRepository::new(pool.clone());
    let mut candidate = None;
    for _ in 0..4 {
        if let RingPreparationOutcome::Candidate(head) = ring
            .prepare(
                &key(),
                &owner,
                fence,
                NonZeroU16::new(10).unwrap(),
                ClaimTiming::new(timing, handoff).unwrap(),
            )
            .await?
        {
            candidate = Some(head);
            break;
        }
    }
    let ClaimOutcome::Claimed(job) = PostgresClaimRepository::new(pool.clone())
        .claim(
            &key(),
            &owner,
            fence,
            &candidate.unwrap(),
            &WorkerId::new("worker-a")?,
            &LeaseToken::new("drill-token")?,
            ClaimTiming::new(timing, handoff).unwrap(),
        )
        .await?
    else {
        panic!("expected claim")
    };
    Ok(ClaimContext {
        job: *job,
        owner,
        fence,
        timing,
        handoff,
    })
}
struct RecoveryAdapters {
    cancellation: PostgresLeasedCancellationRecoveryRepository,
    leased: PostgresLeasedExpiryRepository,
    handoff: PostgresHandoffRecoveryRepository,
    unleased: PostgresExpiryRepository,
    exhausted: PostgresExhaustedLeaseRecoveryRepository,
    window: PostgresInsufficientWindowRecoveryRepository,
    started: PostgresStartedLeaseRecoveryRepository,
    event: CompletionEvent,
}
impl RecoveryAdapters {
    fn new(pool: &sqlx::PgPool) -> Self {
        Self {
            cancellation: PostgresLeasedCancellationRecoveryRepository::new(pool.clone()),
            leased: PostgresLeasedExpiryRepository::new(pool.clone()),
            handoff: PostgresHandoffRecoveryRepository::new(pool.clone()),
            unleased: PostgresExpiryRepository::new(pool.clone()),
            exhausted: PostgresExhaustedLeaseRecoveryRepository::new(pool.clone()),
            window: PostgresInsufficientWindowRecoveryRepository::new(pool.clone()),
            started: PostgresStartedLeaseRecoveryRepository::new(pool.clone()),
            event: event(),
        }
    }
    fn runner<'a>(
        &'a self,
        expiry: Option<&'a dyn ExpiryRepository>,
        handoff: Option<&'a dyn HandoffRecoveryRepository>,
    ) -> RecoveryRunner<'a> {
        RecoveryRunner {
            cancellation: &self.cancellation,
            leased_expiry: &self.leased,
            handoff: handoff.unwrap_or(&self.handoff),
            unleased_expiry: expiry.unwrap_or(&self.unleased),
            exhausted: &self.exhausted,
            insufficient_window: &self.window,
            started: &self.started,
            inputs: RecoveryInputs {
                cancellation_event: &self.event,
                leased_expiry_event: &self.event,
                unleased_expiry_event: &self.event,
                exhausted_event: &self.event,
                insufficient_window_event: &self.event,
                outbox_limits: OutboxLimits::new(1024).unwrap(),
                retry_policy: RetryPolicy::new(2).unwrap(),
                started_retry_delay: Duration::from_secs(60),
            },
            settings: RecoveryRunSettings::new(
                NonZeroU16::new(5).unwrap(),
                Duration::from_millis(50),
                Duration::from_millis(5),
                Duration::from_millis(5),
                Duration::from_millis(5),
            )
            .unwrap(),
        }
    }
}
struct UnavailableExpiry;
impl ExpiryRepository for UnavailableExpiry {
    fn expire_due<'a>(
        &'a self,
        _: NonZeroU16,
        _: &'a ExpiryEvent,
        _: OutboxLimits,
    ) -> ExpiryFuture<'a> {
        Box::pin(async { Err(ExpiryError::Unavailable) })
    }
}
struct PendingHandoff(AtomicUsize);
impl HandoffRecoveryRepository for PendingHandoff {
    fn recover_expired(&self, _: NonZeroU16) -> HandoffRecoveryFuture<'_> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
}
async fn expire_lease(pool: &sqlx::PgPool) {
    sqlx::query("UPDATE scheduler_jobs SET claimed_at=statement_timestamp()-interval '5 minutes',handoff_expires_at=statement_timestamp()-interval '2 minutes',lease_expires_at=statement_timestamp()-interval '1 minute'").execute(pool).await.unwrap();
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn coordinator_loss_takeover_preserves_worker_lease_and_rejects_stale_fence()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let claimed = claim(&f.pool).await?;
    let app = router(&f.pool, Arc::new(RecoveryMetrics::default()));
    sqlx::query("UPDATE scheduler_partitions SET coordinator_expires_at=statement_timestamp()-interval '1 second'").execute(&f.pool).await?;
    let before = scrape(&app).await;
    assert_eq!(
        value(
            &before,
            "wdrr_partition_coordinator_live{target=\"provider_a\"}"
        ),
        0.
    );
    assert_eq!(
        value(&before, "wdrr_partition_leased_jobs{target=\"provider_a\"}"),
        1.
    );
    let next = PostgresCoordinatorRepository::new(f.pool.clone())
        .acquire(
            &key(),
            &CoordinatorId::new("coordinator-b")?,
            Duration::from_secs(30),
        )
        .await?
        .unwrap();
    assert!(next.fence > claimed.fence);
    assert_eq!(
        PostgresRingPreparationRepository::new(f.pool.clone())
            .prepare(
                &key(),
                &claimed.owner,
                claimed.fence,
                NonZeroU16::new(1).unwrap(),
                ClaimTiming::new(claimed.timing, claimed.handoff).unwrap()
            )
            .await?,
        RingPreparationOutcome::StaleCoordinator
    );
    let after = scrape(&app).await;
    assert_eq!(
        value(
            &after,
            "wdrr_partition_coordinator_live{target=\"provider_a\"}"
        ),
        1.
    );
    assert_eq!(
        value(&after, "wdrr_partition_leased_jobs{target=\"provider_a\"}"),
        1.
    );
    let token: String = sqlx::query_scalar("SELECT lease_token FROM scheduler_jobs")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(token, claimed.job.lease_token.as_str());
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn stalled_worker_recovery_counts_returned_commits_before_later_failure_once()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let claimed = claim(&f.pool).await?;
    let metrics = Arc::new(RecoveryMetrics::default());
    let app = router(&f.pool, metrics.clone());
    assert_eq!(
        value(
            &scrape(&app).await,
            "wdrr_partition_unstarted_jobs{target=\"provider_a\"}"
        ),
        1.
    );
    expire_lease(&f.pool).await;
    let adapters = RecoveryAdapters::new(&f.pool);
    assert_eq!(
        adapters
            .runner(Some(&UnavailableExpiry), None)
            .recover_once_observed(metrics.as_ref())
            .await,
        Err(RecoveryRunError::UnleasedExpiry(ExpiryError::Unavailable))
    );
    let observed = scrape(&app).await;
    assert_eq!(
        value(
            &observed,
            "wdrr_partition_leased_jobs{target=\"provider_a\"}"
        ),
        0.
    );
    assert_eq!(
        value(
            &observed,
            "wdrr_recovery_observed_transitions_total{category=\"handoff\"}"
        ),
        1.
    );
    assert_eq!(
        value(
            &observed,
            "wdrr_recovery_batches_total{category=\"unleased_expiry\",outcome=\"failed\"}"
        ),
        1.
    );
    assert_eq!(
        adapters
            .runner(None, None)
            .recover_once_observed(metrics.as_ref())
            .await?,
        0
    );
    assert_eq!(
        value(
            &scrape(&app).await,
            "wdrr_recovery_observed_transitions_total{category=\"handoff\"}"
        ),
        1.
    );
    assert_eq!(
        PostgresAttemptStartRepository::new(f.pool.clone())
            .start(&claimed.job)
            .await?,
        AttemptStartOutcome::StaleLease
    );
    let state:(String,i32,i64,i64,bool)=sqlx::query_as("SELECT j.state,j.previous_attempts,q.head_sequence,q.deficit,p.provider_next_slot_at IS NULL FROM scheduler_jobs j JOIN scheduler_user_queues q USING(namespace,tenant,provider,effective_user) JOIN scheduler_partitions p USING(namespace,tenant,provider)").fetch_one(&f.pool).await?;
    assert_eq!(state, ("pending".into(), 0, 1, 1, true));
    Ok(())
}
struct StalledHandler(AtomicUsize);
impl JobHandler for StalledHandler {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
}
struct Decisions;
impl WorkerDecisions for Decisions {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        Ok(event())
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Ok(event())
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        _: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Ok(event())
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        Ok(Duration::from_secs(1))
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn handler_budget_exhaustion_preserves_uncertainty_until_lease_safe_retry()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let claimed = claim(&f.pool).await?;
    let metrics = Arc::new(RecoveryMetrics::default());
    let app = router(&f.pool, metrics.clone());
    let handler = StalledHandler(AtomicUsize::new(0));
    let start = PostgresAttemptStartRepository::new(f.pool.clone());
    let decline = PostgresDeclineRepository::new(f.pool.clone());
    let success = PostgresSuccessCompletionRepository::new(f.pool.clone());
    let failure = PostgresFailureCompletionRepository::new(f.pool.clone());
    let retry = PostgresRetryRepository::new(f.pool.clone());
    let worker = ClaimWorker {
        start: &start,
        decline: &decline,
        success: &success,
        failure: &failure,
        retry: &retry,
        cancellation: &failure,
        handler: &handler,
        decisions: &Decisions,
        timing: claimed.timing,
        retry_policy: RetryPolicy::new(2)?,
        outbox_limits: OutboxLimits::new(1024)?,
    };
    assert_eq!(
        worker.execute(&claimed.job).await?,
        ClaimExecutionOutcome::HandlerTimedOut
    );
    assert_eq!(handler.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        value(
            &scrape(&app).await,
            "wdrr_partition_leased_jobs{target=\"provider_a\"}"
        ),
        1.
    );
    let adapters = RecoveryAdapters::new(&f.pool);
    assert_eq!(
        adapters
            .runner(None, None)
            .recover_once_observed(metrics.as_ref())
            .await?,
        0
    );
    expire_lease(&f.pool).await;
    assert_eq!(
        adapters
            .runner(None, None)
            .recover_once_observed(metrics.as_ref())
            .await?,
        1
    );
    assert_eq!(
        adapters
            .runner(None, None)
            .recover_once_observed(metrics.as_ref())
            .await?,
        0
    );
    let after = scrape(&app).await;
    assert_eq!(
        value(&after, "wdrr_partition_leased_jobs{target=\"provider_a\"}"),
        0.
    );
    assert_eq!(
        value(
            &after,
            "wdrr_recovery_observed_transitions_total{category=\"started_retry\"}"
        ),
        1.
    );
    let row:(String,i32,bool,i64)=sqlx::query_as("SELECT state,previous_attempts,ready_at>statement_timestamp(),(SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs").fetch_one(&f.pool).await?;
    assert_eq!(row, ("retry_wait".into(), 1, true, 0));
    assert_eq!(handler.0.load(Ordering::Relaxed), 1);
    Ok(())
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn timed_out_cycle_is_local_telemetry_and_shutdown_remains_bounded()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    let adapters = RecoveryAdapters::new(&f.pool);
    let pending = PendingHandoff(AtomicUsize::new(0));
    let runner = adapters.runner(None, Some(&pending));
    let metrics = RecoveryMetrics::default();
    let (stop, mut receiver) = watch::channel(false);
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(runner.run_observed(&mut receiver, &metrics), async {
            loop {
                if metrics.snapshot().cycle_timeouts > 0 && pending.0.load(Ordering::Relaxed) > 0 {
                    stop.send(true).unwrap();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .0
    })
    .await??;
    let s = metrics.snapshot();
    assert!(s.cycle_timeouts >= 1);
    assert_eq!(s.batches[2].completed, 0);
    assert_eq!(s.batches[2].failed, 0);
    assert_eq!(s.batches[2].observed_transitions, 0);
    let row: (String, i64) =
        sqlx::query_as("SELECT state,(SELECT count(*) FROM scheduler_outbox) FROM scheduler_jobs")
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(row, ("pending".into(), 0));
    Ok(())
}
struct OutagePublisher {
    calls: AtomicUsize,
    ids: Mutex<Vec<String>>,
    entered: Notify,
    release: Notify,
    stop: watch::Sender<bool>,
}
impl OutboxPublisher for OutagePublisher {
    fn publish<'a>(&'a self, e: &'a OutboxEnvelope) -> PublishFuture<'a> {
        Box::pin(async move {
            self.ids.lock().unwrap().push(e.delivery_id.to_string());
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                self.entered.notify_one();
                self.release.notified().await;
                Err(PublishError::new(
                    ErrorCode::new("transport-unavailable").unwrap(),
                ))
            } else {
                self.stop.send(true).unwrap();
                Ok(())
            }
        })
    }
}
#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn publisher_outage_backlog_recovers_with_same_delivery_and_no_recovery_inference()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    sqlx::query("INSERT INTO scheduler_outbox(delivery_id,job_id,transition_version,event_type,payload_version,body) VALUES('drill-delivery','sample-job',1,'job.updated',1,''::bytea)").execute(&f.pool).await?;
    let counters = Arc::new(RecoveryMetrics::default());
    let app = router(&f.pool, counters.clone());
    assert_eq!(
        value(&scrape(&app).await, "wdrr_outbox_ready_deliveries"),
        1.
    );
    let (stop, mut rx) = watch::channel(false);
    let publisher = Arc::new(OutagePublisher {
        calls: AtomicUsize::new(0),
        ids: Mutex::new(Vec::new()),
        entered: Notify::new(),
        release: Notify::new(),
        stop,
    });
    let runner = OutboxRunner::new(
        PostgresOutboxDispatcher::new(f.pool.clone()),
        OutboxRunSettings::new(
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_millis(5),
            Duration::from_millis(5),
        )?,
    );
    let p = publisher.clone();
    let task = tokio::spawn(async move { runner.run(p.as_ref(), &mut rx).await });
    tokio::time::timeout(Duration::from_secs(2), publisher.entered.notified()).await?;
    let held = scrape(&app).await;
    assert_eq!(value(&held, "wdrr_outbox_claimed_deliveries"), 1.);
    assert_eq!(value(&held, "wdrr_outbox_ready_deliveries"), 0.);
    // Expire only this disposable fixture's claim to avoid a wall-clock sleep.
    sqlx::query(
        "UPDATE scheduler_outbox SET claim_expires_at=statement_timestamp()-interval '1 second'",
    )
    .execute(&f.pool)
    .await?;
    publisher.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), task).await???;
    let after = scrape(&app).await;
    assert_eq!(value(&after, "wdrr_outbox_sampled_deliveries"), 0.);
    assert_eq!(value(&after, "wdrr_outbox_sample_complete"), 1.);
    assert!(
        !after
            .lines()
            .any(|l| l.starts_with("wdrr_outbox_oldest_age_seconds "))
    );
    assert_eq!(
        *publisher.ids.lock().unwrap(),
        vec!["drill-delivery".to_owned(), "drill-delivery".to_owned()]
    );
    assert!(
        counters
            .snapshot()
            .batches
            .iter()
            .all(|b| b.observed_transitions == 0)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires Docker or WDRR_TEST_DATABASE_URL"]
async fn metrics_scrape_with_read_only_connections_preserves_all_durable_state()
-> Result<(), Box<dyn std::error::Error>> {
    let (f, _) = support::setup().await?;
    async fn snapshot(pool: &sqlx::PgPool) -> String {
        sqlx::query_scalar("SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j)) FROM scheduler_jobs j),'queues',(SELECT jsonb_agg(to_jsonb(q)) FROM scheduler_user_queues q),'partition',(SELECT jsonb_agg(to_jsonb(p)) FROM scheduler_partitions p),'capacity',(SELECT jsonb_agg(to_jsonb(c)) FROM scheduler_capacity c),'rates',(SELECT jsonb_agg(to_jsonb(r)) FROM scheduler_user_rates r),'outbox',(SELECT jsonb_agg(to_jsonb(o)) FROM scheduler_outbox o),'audit',(SELECT jsonb_agg(to_jsonb(a) ORDER BY audit_id) FROM scheduler_audit a))::text").fetch_one(pool).await.unwrap()
    }
    let before = snapshot(&f.pool).await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|c, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only=on")
                    .execute(c)
                    .await?;
                Ok(())
            })
        })
        .connect_with(f.pool.connect_options().as_ref().clone())
        .await?;
    let b = scrape(&router(&pool, Arc::new(RecoveryMetrics::default()))).await;
    assert_eq!(
        value(&b, "wdrr_partition_pending_jobs{target=\"provider_a\"}"),
        1.
    );
    assert_eq!(
        value(
            &b,
            "wdrr_eligibility_eligible_queues{target=\"provider_a\"}"
        ),
        1.
    );
    assert_eq!(value(&b, "wdrr_outbox_sample_complete"), 1.);
    assert_eq!(before, snapshot(&f.pool).await);
    pool.close().await;
    Ok(())
}
