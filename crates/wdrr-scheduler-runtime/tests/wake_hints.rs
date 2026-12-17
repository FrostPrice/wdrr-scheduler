//! Exercise opt-in runner gates through public ports and a monotonic test clock.
use std::{
    num::NonZeroU16,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::{sync::watch, time::Instant};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::*;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Idle,
    InvalidHandoff,
    InvalidWorker,
    InvalidCoordinator(Duration),
    Rate,
    Capacity,
    Continue,
    UserRate,
    StaleCandidate,
    StaleCoordinator,
    PartitionUnavailable,
    Busy,
    StopQueued,
    StopOnUnlock,
    StopOnClaim,
    FailedShutdownDecline,
    StartUnavailable,
    StopDuringBackoff,
    StartInvalid,
    FailQueued,
    CoordinatorError,
    RingError,
    ClaimError,
    Timeout,
}
struct DispatchPorts {
    mode: Mode,
    stop: watch::Sender<bool>,
    calls: AtomicUsize,
    times: Mutex<Vec<Instant>>,
    declines: AtomicUsize,
}
impl CoordinatorRepository for DispatchPorts {
    fn acquire<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async move {
            self.times.lock().unwrap().push(Instant::now());
            if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
                self.stop.send_replace(true);
            }
            match self.mode {
                Mode::StopQueued | Mode::StopOnUnlock | Mode::FailQueued => {
                    // Let the second lane queue behind this in-flight dispatch.
                    tokio::task::yield_now().await;
                    if matches!(self.mode, Mode::FailQueued) {
                        return Err(CoordinatorError::FenceExhausted);
                    }
                    self.stop.send_replace(true);
                    if matches!(self.mode, Mode::StopQueued) {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Ok(None)
                }
                Mode::Busy => Ok(None),
                Mode::CoordinatorError => Err(CoordinatorError::Unavailable),
                Mode::Timeout => std::future::pending().await,
                _ => Ok(Some(CoordinatorLease {
                    fence: SchedulerFence::new(1).unwrap(),
                    expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(100),
                })),
            }
        })
    }
    fn renew<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        unreachable!()
    }
}
impl RingPreparationRepository for DispatchPorts {
    fn prepare<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: NonZeroU16,
        _: ClaimTiming,
    ) -> RingPreparationFuture<'a> {
        Box::pin(async move {
            Ok(match self.mode {
                Mode::Continue => RingPreparationOutcome::Continue,
                Mode::StaleCoordinator => RingPreparationOutcome::StaleCoordinator,
                Mode::PartitionUnavailable => RingPreparationOutcome::PartitionUnavailable,
                Mode::RingError => return Err(RingPreparationError::Unavailable),
                Mode::Rate
                | Mode::Capacity
                | Mode::UserRate
                | Mode::StaleCandidate
                | Mode::StopOnClaim
                | Mode::FailedShutdownDecline
                | Mode::StartUnavailable
                | Mode::StopDuringBackoff
                | Mode::StartInvalid
                | Mode::ClaimError => RingPreparationOutcome::Candidate(PreparedHead {
                    effective_user: EffectiveUserId::new("user").unwrap(),
                    job_id: JobId::new("job").unwrap(),
                }),
                _ => RingPreparationOutcome::NoActiveQueue,
            })
        })
    }
}
impl ClaimRepository for DispatchPorts {
    fn claim<'a>(
        &'a self,
        key: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        head: &'a PreparedHead,
        worker: &'a WorkerId,
        token: &'a LeaseToken,
        _: ClaimTiming,
    ) -> ClaimFuture<'a> {
        Box::pin(async move {
            match self.mode {
                Mode::UserRate => Ok(ClaimOutcome::UserRateUnavailable),
                Mode::Rate => Ok(ClaimOutcome::RateUnavailable),
                Mode::Capacity => Ok(ClaimOutcome::CapacityUnavailable),
                Mode::StaleCandidate => Ok(ClaimOutcome::StaleCandidate),
                Mode::ClaimError => Err(ClaimError::Unavailable),
                Mode::StopOnClaim
                | Mode::FailedShutdownDecline
                | Mode::StartUnavailable
                | Mode::StopDuringBackoff
                | Mode::StartInvalid => {
                    if self.calls.load(Ordering::SeqCst) == 2 {
                        assert_eq!(token.as_str(), "token-1");
                        return Ok(ClaimOutcome::StaleCoordinator);
                    }
                    assert_eq!(token.as_str(), "token-0");
                    if matches!(self.mode, Mode::StopOnClaim | Mode::FailedShutdownDecline) {
                        self.stop.send_replace(true);
                    }
                    Ok(ClaimOutcome::Claimed(Box::new(ClaimedJob {
                        job: NewJob {
                            id: head.job_id.clone(),
                            partition: key.clone(),
                            effective_user: head.effective_user.clone(),
                            original_user: None,
                            application_reference: ApplicationReferenceId::new("request").unwrap(),
                            cost: JobCost::new(1).unwrap(),
                            payload: JobPayload::Inline {
                                version: NonZeroU16::MIN,
                                bytes: vec![],
                            },
                            expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(60),
                        },
                        worker: worker.clone(),
                        lease_token: token.clone(),
                        previous_attempts: 0,
                        lease_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(30),
                        handoff_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(2),
                    })))
                }
                _ => unreachable!(),
            }
        })
    }
}
struct Tokens(AtomicUsize);
impl LeaseTokenSource for Tokens {
    fn next_token(&self) -> LeaseToken {
        LeaseToken::new(format!("token-{}", self.0.fetch_add(1, Ordering::SeqCst))).unwrap()
    }
}
struct Hint {
    calls: AtomicUsize,
    stall: bool,
}
impl PartitionWakeInspectionRepository for Hint {
    fn partition_wake_hint<'a>(
        &'a self,
        _: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>> {
        Box::pin(async move {
            assert_eq!(limit.get(), 2);
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.stall {
                return std::future::pending().await;
            }
            Ok(Some(PartitionWakeHint {
                observed_at: SystemTime::UNIX_EPOCH,
                sampled_count: 1,
                complete: true,
                next_timed_opportunity_at: Some(SystemTime::UNIX_EPOCH + Duration::from_millis(20)),
            }))
        })
    }
}
struct Never;
macro_rules! unused_port {($port:ident,fn $method:ident<$lt:lifetime>($($args:tt)*)->$ret:ty)=>{impl $port for Never {fn $method<$lt>($($args)*)->$ret {unreachable!("idle polling cannot execute worker paths")}}};}
impl AttemptStartRepository for DispatchPorts {
    fn start<'a>(&'a self, _: &'a ClaimedJob) -> AttemptStartFuture<'a> {
        Box::pin(async move {
            match self.mode {
                Mode::StartUnavailable => Err(AttemptStartError::Unavailable),
                Mode::StopDuringBackoff => {
                    let stop = self.stop.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(3)).await;
                        stop.send_replace(true);
                    });
                    Err(AttemptStartError::Unavailable)
                }
                Mode::StartInvalid => Err(AttemptStartError::InconsistentState),
                _ => panic!("unexpected start after shutdown"),
            }
        })
    }
}
impl DeclineRepository for DispatchPorts {
    fn decline<'a>(&'a self, _: &'a ClaimedJob) -> DeclineFuture<'a> {
        Box::pin(async move {
            self.declines.fetch_add(1, Ordering::SeqCst);
            match self.mode {
                Mode::StopOnClaim => Ok(DeclineOutcome::Declined {
                    truncated_credit: 0,
                }),
                Mode::FailedShutdownDecline => Err(DeclineError::Unavailable),
                _ => panic!("unexpected decline"),
            }
        })
    }
}
unused_port!(SuccessCompletionRepository,fn complete_success<'a>(&'a self,_:&'a StartedAttempt,_:&'a SuccessEvent,_:OutboxLimits)->SuccessCompletionFuture<'a>);
unused_port!(FailureCompletionRepository,fn complete_failure<'a>(&'a self,_:&'a StartedAttempt,_:&'a FailureEvent,_:OutboxLimits)->FailureCompletionFuture<'a>);
unused_port!(RetryRepository,fn schedule_retry<'a>(&'a self,_:&'a StartedAttempt,_:RetryPolicy,_:Duration)->RetryFuture<'a>);
unused_port!(StartedCancellationRepository,fn acknowledge<'a>(&'a self,_:&'a StartedAttempt,_:&'a CancellationEvent,_:OutboxLimits)->StartedCancellationFuture<'a>);
unused_port!(JobHandler,fn execute<'a>(&'a self,_:&'a StartedAttempt)->HandlerFuture<'a>);
impl WorkerDecisions for Never {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        unreachable!()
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
async fn run(
    mode: Mode,
    enabled: bool,
    floor: u64,
    continuations: u16,
    pool_mode: bool,
) -> (Result<(), PartitionRunError>, usize, Vec<Instant>) {
    let (tx, mut rx) = watch::channel(false);
    let ports = DispatchPorts {
        mode,
        stop: tx,
        calls: AtomicUsize::new(0),
        times: Mutex::default(),
        declines: AtomicUsize::new(0),
    };
    let hint = Hint {
        calls: AtomicUsize::new(0),
        stall: pool_mode,
    };
    let hints = PartitionWakeHints::new(
        &hint,
        EligibilityLimit::new(2).unwrap(),
        Duration::from_millis(50),
        Duration::from_millis(floor),
    )
    .unwrap();
    let key = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    let owner = CoordinatorId::new("owner").unwrap();
    let worker = WorkerId::new("worker").unwrap();
    let tokens = Tokens(AtomicUsize::new(0));
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap();
    let lane = |worker_id| PartitionRunner {
        dispatch: PartitionDispatch {
            coordinator: &ports,
            ring: &ports,
            claim: &ports,
            partition: &key,
            owner: &owner,
            coordinator_lease: Duration::from_secs(10),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff: HandoffLimits::new(
                1,
                Duration::from_secs(2),
                Duration::from_millis(1),
                ProviderLimits::new(Duration::from_micros(1), 1).unwrap(),
                timing,
            )
            .unwrap(),
        },
        worker: ClaimWorker {
            start: &ports,
            decline: &ports,
            success: &Never,
            failure: &Never,
            retry: &Never,
            cancellation: &Never,
            handler: &Never,
            decisions: &Never,
            timing,
            retry_policy: RetryPolicy::new(2).unwrap(),
            outbox_limits: OutboxLimits::new(16).unwrap(),
        },
        worker_id,
        tokens: &tokens,
        settings: PartitionRunSettings::new(
            Duration::from_millis(5),
            Duration::from_millis(if pool_mode && floor > 100 && worker_id == &worker {
                200
            } else {
                100
            }),
            Duration::from_millis(30),
            NonZeroU16::new(continuations).unwrap(),
        )
        .unwrap(),
    };
    let result = if pool_mode {
        let second = WorkerId::new("second-worker").unwrap();
        let mut other = lane(&second);
        if matches!(mode, Mode::InvalidHandoff) {
            // Valid individually, but this lease cannot fit the two-second handoff.
            other.dispatch.timing = ExecutionTiming::new(
                Duration::from_millis(10),
                Duration::from_secs(1),
                Duration::from_secs(60),
            )
            .unwrap();
            other.worker.timing = other.dispatch.timing;
        } else if matches!(mode, Mode::InvalidWorker) {
            other.worker.timing = ExecutionTiming::new(
                Duration::from_secs(5),
                Duration::from_secs(30),
                Duration::from_secs(60),
            )
            .unwrap();
        } else if let Mode::InvalidCoordinator(duration) = mode {
            other.dispatch.coordinator_lease = duration;
        } else if !enabled
            && !matches!(
                mode,
                Mode::StopQueued
                    | Mode::StopOnUnlock
                    | Mode::FailQueued
                    | Mode::StopOnClaim
                    | Mode::FailedShutdownDecline
            )
        {
            other.dispatch.coordinator_lease = Duration::from_millis(5);
        }
        let pool = PartitionPool::new(vec![lane(&worker), other]).unwrap();
        let result = if enabled {
            pool.run_with_wake_hints(&mut rx, &hints).await
        } else {
            pool.run(&mut rx).await
        };
        result.map_err(|error| {
            let PartitionPoolError::Lane { index, error } = error else {
                panic!("unexpected pool error");
            };
            assert_eq!(
                index,
                usize::from(!matches!(
                    mode,
                    Mode::FailQueued | Mode::FailedShutdownDecline
                ))
            );
            error
        })
    } else {
        let runner = lane(&worker);
        if enabled {
            runner.run_with_wake_hints(&mut rx, &hints).await
        } else {
            runner.run(&mut rx).await
        }
    };
    if matches!(
        mode,
        Mode::InvalidHandoff | Mode::InvalidWorker | Mode::InvalidCoordinator(_)
    ) {
        assert_eq!(tokens.0.load(Ordering::SeqCst), 0);
    } else if matches!(
        mode,
        Mode::StopQueued | Mode::StopOnUnlock | Mode::FailQueued
    ) {
        assert_eq!(tokens.0.load(Ordering::SeqCst), 1);
    }
    assert_eq!(
        ports.declines.load(Ordering::SeqCst),
        usize::from(matches!(
            mode,
            Mode::StopOnClaim | Mode::FailedShutdownDecline
        ))
    );
    (
        result,
        hint.calls.load(Ordering::SeqCst),
        ports.times.into_inner().unwrap(),
    )
}
#[tokio::test(start_paused = true)]
async fn idle_rate_and_configured_continuation_yields_consult_hints() {
    for mode in [
        Mode::Idle,
        Mode::Rate,
        Mode::Capacity,
        Mode::Continue,
        Mode::StaleCandidate,
        Mode::StaleCoordinator,
        Mode::PartitionUnavailable,
        Mode::Busy,
        Mode::CoordinatorError,
        Mode::RingError,
        Mode::ClaimError,
        Mode::Timeout,
    ] {
        let (result, calls, times) = run(mode, true, 2, 1, false).await;
        assert_eq!(result, Ok(()));
        assert_eq!(times.len(), 2);
        let eligible = matches!(
            mode,
            Mode::Idle | Mode::Rate | Mode::Continue | Mode::StaleCandidate
        );
        assert_eq!(calls, usize::from(eligible), "{mode:?}");
        let expected = if eligible {
            20
        } else if matches!(mode, Mode::Continue | Mode::StaleCandidate) {
            100
        } else if matches!(mode, Mode::Timeout) {
            35
        } else {
            30
        };
        let elapsed = times[1] - times[0];
        assert!(
            elapsed >= Duration::from_millis(expected)
                && elapsed <= Duration::from_millis(expected + 1),
            "{mode:?}: {elapsed:?}"
        );
    }
}
#[tokio::test(start_paused = true)]
async fn legacy_entry_keeps_polling_and_invalid_hint_floor_refuses_before_dispatch() {
    let (result, calls, times) = run(Mode::Idle, false, 2, 1, false).await;
    assert_eq!(result, Ok(()));
    assert_eq!(calls, 0);
    assert_eq!(times[1] - times[0], Duration::from_millis(100));
    let (result, calls, times) = run(Mode::Idle, true, 101, 1, false).await;
    assert_eq!(result, Err(PartitionRunError::InvalidTiming));
    assert_eq!(calls, 0);
    assert!(times.is_empty());
}

#[tokio::test(start_paused = true)]
async fn earlier_continuations_resume_promptly_without_reading_hints() {
    for mode in [Mode::Continue, Mode::StaleCandidate, Mode::UserRate] {
        let (result, calls, times) = run(mode, true, 2, 3, false).await;
        assert_eq!(result, Ok(()));
        assert_eq!(calls, 0);
        assert_eq!(times[1] - times[0], Duration::ZERO);
    }
}

#[tokio::test(start_paused = true)]
async fn pool_releases_dispatch_lock_before_a_stalled_hint_and_drains_on_stop() {
    for mode in [Mode::Idle, Mode::Rate, Mode::Continue, Mode::StaleCandidate] {
        let (result, calls, times) = run(mode, true, 2, 1, true).await;
        assert_eq!(result, Ok(()));
        // The second lane requests shutdown in its dispatch poll. Only
        // the first lane may begin a hint read.
        assert_eq!(calls, 1, "{mode:?}");
        assert_eq!(times.len(), 2);
        assert_eq!(
            times[1] - times[0],
            Duration::ZERO,
            "sibling dispatch waited for hint I/O"
        );
    }
}
#[tokio::test(start_paused = true)]
async fn pool_validates_every_lane_before_any_dispatch() {
    for enabled in [false, true] {
        let (result, calls, times) = run(Mode::Idle, enabled, 101, 1, true).await;
        assert_eq!(result, Err(PartitionRunError::InvalidTiming));
        assert_eq!(calls, 0);
        assert!(times.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn pool_rejects_invalid_timing_before_starting_the_first_lane() {
    for mode in [
        Mode::InvalidHandoff,
        Mode::InvalidWorker,
        Mode::InvalidCoordinator(Duration::new(1, 1)),
        Mode::InvalidCoordinator(Duration::from_secs(8_500_000_000_000)),
        Mode::InvalidCoordinator(Duration::from_micros(i64::MAX as u64 + 1)),
    ] {
        for enabled in [false, true] {
            let (result, calls, times) = run(mode, enabled, 2, 1, true).await;
            assert_eq!(result, Err(PartitionRunError::InvalidTiming));
            assert_eq!(calls, 0);
            assert!(times.is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn queued_lane_stops_before_dispatch_on_shutdown_or_sibling_failure() {
    for enabled in [false, true] {
        for (mode, expected) in [
            (Mode::StopQueued, Ok(())),
            (Mode::StopOnUnlock, Ok(())),
            (
                Mode::FailQueued,
                Err(PartitionRunError::Dispatch(DispatchError::Coordinator(
                    CoordinatorError::FenceExhausted,
                ))),
            ),
        ] {
            let (result, hints, times) = run(mode, enabled, 2, 1, true).await;
            assert_eq!(result, expected);
            assert_eq!(hints, 0);
            assert_eq!(
                times.len(),
                1,
                "queued lane acquired coordinator after {mode:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_in_claim_poll_declines_before_start_and_reports_decline_errors() {
    for pool in [false, true] {
        for hints in [false, true] {
            for mode in [Mode::StopOnClaim, Mode::FailedShutdownDecline] {
                let (result, reads, times) = run(mode, hints, 2, 1, pool).await;
                let expected = if matches!(mode, Mode::FailedShutdownDecline) {
                    Err(PartitionRunError::Worker(ClaimExecutionError::Decline(
                        DeclineError::Unavailable,
                    )))
                } else {
                    Ok(())
                };
                assert_eq!(result, expected);
                assert_eq!((reads, times.len()), (0, 1));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unavailable_start_waits_for_fresh_dispatch_or_shutdown() {
    for hints in [false, true] {
        let run_start = run(Mode::StartUnavailable, hints, 2, 1, false);
        #[cfg(feature = "telemetry")]
        let run_start = check_unavailable_warning(run_start);
        let (result, reads, times) = run_start.await;
        assert_eq!(result, Ok(()));
        assert_eq!((reads, times.len()), (0, 2));
        assert_eq!(times[1] - times[0], Duration::from_millis(30));

        let (result, reads, times) = run(Mode::StopDuringBackoff, hints, 2, 1, false).await;
        assert_eq!(result, Ok(()));
        assert_eq!((reads, times.len()), (0, 1));
        assert!(times[0].elapsed() < Duration::from_millis(30));

        let (result, _, times) = run(Mode::StartInvalid, hints, 2, 1, false).await;
        assert_eq!(
            result,
            Err(PartitionRunError::Worker(ClaimExecutionError::Start(
                AttemptStartError::InconsistentState
            )))
        );
        assert_eq!(times.len(), 1);
    }
}

#[cfg(feature = "telemetry")]
async fn check_unavailable_warning<T>(operation: impl Future<Output = T>) -> T {
    use std::sync::Arc;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() == "wdrr_scheduler_runtime::partition_runner" {
                assert_eq!(*event.metadata().level(), tracing::Level::WARN);
                event.record(
                    &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        assert_eq!(field.name(), "message");
                        self.0.lock().unwrap().push(format!("{value:?}"));
                    },
                );
            }
        }
    }

    let warnings = Warnings::default();
    let result = operation
        .with_subscriber(tracing_subscriber::registry().with(warnings.clone()))
        .await;
    assert_eq!(
        warnings.0.lock().unwrap().as_slice(),
        ["worker write unavailable, delaying dispatch"]
    );
    result
}
