#![cfg(feature = "telemetry")]
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::{
    Resource,
    metrics::{
        InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    },
};
use std::{collections::BTreeMap, num::NonZeroU16, time::Duration};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::*;
fn sdk() -> (
    SdkMeterProvider,
    InMemoryMetricExporter,
    RuntimeMetricsLayer,
) {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_resource(Resource::builder_empty().build())
        .with_reader(
            PeriodicReader::builder(exporter.clone())
                .with_interval(Duration::from_secs(3600))
                .build(),
        )
        .build();
    let layer = RuntimeMetricsLayer::new(
        &provider.meter("runtime-test"),
        RuntimeHistogramBounds::new(vec![0.001, 0.01, 1.0]).unwrap(),
    );
    (provider, exporter, layer)
}
fn counts(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> BTreeMap<String, u64> {
    provider.force_flush().unwrap();
    let mut counts = BTreeMap::new();
    for resource in exporter.get_finished_metrics().unwrap() {
        assert_eq!(resource.resource().iter().count(), 0);
        for scope in resource.scope_metrics() {
            for metric in scope.metrics() {
                assert_eq!(metric.name(), RuntimeMetricsLayer::DURATION_METRIC);
                assert_eq!(metric.unit(), "s");
                let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
                    panic!("unexpected metric type")
                };
                for point in histogram.data_points() {
                    let attrs: Vec<_> = point.attributes().collect();
                    assert_eq!(attrs.len(), 1);
                    assert_eq!(attrs[0].key.as_str(), "operation");
                    assert_eq!(point.bounds().collect::<Vec<_>>(), [0.001, 0.01, 1.0]);
                    assert_eq!(point.bucket_counts().sum::<u64>(), point.count());
                    assert!(point.sum().is_finite() && point.sum() >= 0.0);
                    counts.insert(attrs[0].value.to_string(), point.count());
                }
            }
        }
    }
    counts
}
#[test]
fn bounds_are_explicit_finite_positive_strictly_increasing_and_bounded() {
    for invalid in [
        vec![],
        vec![0.0],
        vec![-1.0],
        vec![f64::NAN],
        vec![f64::INFINITY],
        vec![1.0, 1.0],
        vec![2.0, 1.0],
        vec![1.0; 33],
    ] {
        assert_eq!(
            RuntimeHistogramBounds::new(invalid),
            Err(HistogramBoundsError)
        );
    }
    let values: Vec<f64> = (1..=32).map(f64::from).collect();
    assert_eq!(
        RuntimeHistogramBounds::new(values.clone())
            .unwrap()
            .seconds(),
        values
    );
    assert!(!HistogramBoundsError.to_string().contains("NaN"));
}
#[test]
fn only_exact_operations_are_counted_and_fields_events_and_long_running_spans_are_ignored() {
    let (provider, exporter, layer) = sdk();
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let spans = [
            tracing::info_span!(target:"wdrr_scheduler_runtime::dispatch","wdrr.partition.dispatch",secret="private-job",later=tracing::field::Empty),
            tracing::info_span!(target:"wdrr_scheduler_runtime::worker","wdrr.worker.execute"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::worker","wdrr.worker.handler"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::recovery_runner","wdrr.recovery.cycle"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::outbox","wdrr.outbox.dispatch"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::retention","wdrr.retention.pass"),
            tracing::info_span!(target:"application","wdrr.partition.dispatch",secret="private-tenant"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::dispatch","unrecognized",secret="private-token"),
            tracing::info_span!(target:"wdrr_scheduler_runtime::partition_runner","wdrr.partition.run"),
        ];
        spans[0].record("later", "private-payload");
        tracing::info!(secret = "private-credential", "unrelated application event");
        drop(spans);
    });
    let counts = counts(&provider, &exporter);
    assert_eq!(counts.len(), 6);
    assert!(counts.values().all(|count| *count == 1));
    provider.shutdown().unwrap();
}
struct DispatchPorts(u8);
impl CoordinatorRepository for DispatchPorts {
    fn acquire<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async move {
            match self.0 {
                0 => Ok(None),
                1 => Err(CoordinatorError::Unavailable),
                _ => std::future::pending().await,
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
        unreachable!()
    }
}
impl ClaimRepository for DispatchPorts {
    fn claim<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: &'a PreparedHead,
        _: &'a WorkerId,
        _: &'a LeaseToken,
        _: ClaimTiming,
    ) -> ClaimFuture<'a> {
        unreachable!()
    }
}
async fn dispatch(mode: u8) -> Result<DispatchOutcome, DispatchError> {
    let ports = DispatchPorts(mode);
    let key = PartitionKey::new(
        NamespaceId::new("private-namespace").unwrap(),
        TenantId::new("private-tenant").unwrap(),
        ProviderId::new("private-provider").unwrap(),
    );
    let owner = CoordinatorId::new("private-owner").unwrap();
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .unwrap();
    PartitionDispatch {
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
    }
    .dispatch_once(
        &WorkerId::new("private-worker").unwrap(),
        &LeaseToken::new("private-token").unwrap(),
    )
    .await
}
#[tokio::test(start_paused = true)]
async fn actual_dispatch_success_error_and_dropped_future_record_local_span_counts() {
    let (provider, exporter, layer) = sdk();
    async {
        assert_eq!(
            dispatch(0).await.unwrap(),
            DispatchOutcome::CoordinatorUnavailable
        );
        assert_eq!(
            dispatch(1).await,
            Err(DispatchError::Coordinator(CoordinatorError::Unavailable))
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), dispatch(2))
                .await
                .is_err()
        );
    }
    .with_subscriber(tracing_subscriber::registry().with(layer))
    .await;
    assert_eq!(
        counts(&provider, &exporter),
        BTreeMap::from([("partition_dispatch".into(), 3)])
    );
    provider.shutdown().unwrap();
}
#[tokio::test]
async fn scoped_subscribers_are_independent_and_no_global_collection_is_installed() {
    let (first, a, layer_a) = sdk();
    let (second, b, layer_b) = sdk();
    let a_task = async {
        dispatch(0).await.unwrap();
    }
    .with_subscriber(tracing_subscriber::registry().with(layer_a));
    let b_task = async {
        dispatch(0).await.unwrap();
        dispatch(1).await.unwrap_err();
    }
    .with_subscriber(tracing_subscriber::registry().with(layer_b));
    tokio::join!(a_task, b_task);
    dispatch(0).await.unwrap();
    assert_eq!(
        counts(&first, &a),
        BTreeMap::from([("partition_dispatch".into(), 1)])
    );
    assert_eq!(
        counts(&second, &b),
        BTreeMap::from([("partition_dispatch".into(), 2)])
    );
    first.shutdown().unwrap();
    second.shutdown().unwrap();
}
#[test]
fn duplicate_installation_does_not_panic_or_double_count() {
    let (provider, exporter, one) = sdk();
    let two = RuntimeMetricsLayer::new(
        &provider.meter("runtime-test"),
        RuntimeHistogramBounds::new(vec![0.001, 0.01, 1.0]).unwrap(),
    );
    tracing::subscriber::with_default(tracing_subscriber::registry().with(one).with(two), || {
        drop(
            tracing::info_span!(target:"wdrr_scheduler_runtime::dispatch","wdrr.partition.dispatch"),
        );
    });
    assert_eq!(
        counts(&provider, &exporter),
        BTreeMap::from([("partition_dispatch".into(), 1)])
    );
    provider.shutdown().unwrap();
}

struct WorkerPorts;
impl AttemptStartRepository for WorkerPorts {
    fn start<'a>(&'a self, claim: &'a ClaimedJob) -> AttemptStartFuture<'a> {
        Box::pin(async move {
            Ok(AttemptStartOutcome::Started(Box::new(
                StartedAttempt::from_committed_start(claim.clone()).unwrap(),
            )))
        })
    }
}
impl JobHandler for WorkerPorts {
    fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            panic!("resumed a handler after its budget elapsed")
        })
    }
}
macro_rules! unused_port {($port:ident,fn $method:ident<$lt:lifetime>($($args:tt)*)->$ret:ty)=>{impl $port for WorkerPorts {fn $method<$lt>($($args)*)->$ret {unreachable!("timed-out synthetic handler cannot complete or decline")}}};}
unused_port!(DeclineRepository,fn decline<'a>(&'a self,_:&'a ClaimedJob)->DeclineFuture<'a>);
unused_port!(SuccessCompletionRepository,fn complete_success<'a>(&'a self,_:&'a StartedAttempt,_:&'a SuccessEvent,_:OutboxLimits)->SuccessCompletionFuture<'a>);
unused_port!(FailureCompletionRepository,fn complete_failure<'a>(&'a self,_:&'a StartedAttempt,_:&'a FailureEvent,_:OutboxLimits)->FailureCompletionFuture<'a>);
unused_port!(RetryRepository,fn schedule_retry<'a>(&'a self,_:&'a StartedAttempt,_:RetryPolicy,_:Duration)->RetryFuture<'a>);
unused_port!(StartedCancellationRepository,fn acknowledge<'a>(&'a self,_:&'a StartedAttempt,_:&'a CancellationEvent,_:OutboxLimits)->StartedCancellationFuture<'a>);
impl WorkerDecisions for WorkerPorts {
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
#[tokio::test(start_paused = true)]
async fn actual_handler_timeout_closes_child_and_worker_spans_without_terminal_action() {
    use std::time::SystemTime;
    let (provider, exporter, layer) = sdk();
    let partition = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    let now = SystemTime::now();
    let claim = ClaimedJob {
        job: NewJob {
            id: JobId::new("private-job").unwrap(),
            partition,
            effective_user: EffectiveUserId::new("private-user").unwrap(),
            original_user: None,
            application_reference: ApplicationReferenceId::new("private-reference").unwrap(),
            cost: JobCost::new(1).unwrap(),
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: b"private-payload".to_vec(),
            },
            expires_at: now + Duration::from_secs(60),
        },
        worker: WorkerId::new("private-worker").unwrap(),
        lease_token: LeaseToken::new("private-token").unwrap(),
        lease_expires_at: now + Duration::from_secs(30),
        handoff_expires_at: now + Duration::from_secs(1),
        previous_attempts: 0,
    };
    let worker = ClaimWorker {
        start: &WorkerPorts,
        decline: &WorkerPorts,
        success: &WorkerPorts,
        failure: &WorkerPorts,
        retry: &WorkerPorts,
        cancellation: &WorkerPorts,
        handler: &WorkerPorts,
        decisions: &WorkerPorts,
        timing: ExecutionTiming::new(
            Duration::from_millis(10),
            Duration::from_secs(30),
            Duration::from_secs(60),
        )
        .unwrap(),
        retry_policy: RetryPolicy::new(2).unwrap(),
        outbox_limits: OutboxLimits::new(16).unwrap(),
    };
    let (result, ()) = tokio::join!(
        biased;
        worker
            .execute(&claim)
            .with_subscriber(tracing_subscriber::registry().with(layer)),
        tokio::time::advance(Duration::from_millis(30))
    );
    assert_eq!(result.unwrap(), ClaimExecutionOutcome::HandlerTimedOut);
    assert_eq!(
        counts(&provider, &exporter),
        BTreeMap::from([("handler".into(), 1), ("worker_execute".into(), 1)])
    );
    provider.shutdown().unwrap();
}
struct BadRetention;
impl RetentionRepository for BadRetention {
    fn scrub<'a>(&'a self, _: &'a RetentionCommand) -> RetentionFuture<'a> {
        Box::pin(async { Err(RetentionError::CorruptRow) })
    }
}
#[tokio::test]
async fn actual_retention_failure_closes_one_bounded_pass_and_ignores_long_run_span() {
    let (provider, exporter, layer) = sdk();
    let runner = RetentionRunner::new(
        BadRetention,
        RetentionRunSettings::new(
            Some(RetentionWindow::new(Duration::from_secs(1)).unwrap()),
            None,
            RetentionLimit::new(1).unwrap(),
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap(),
        ActorId::new("private-actor").unwrap(),
        ErrorCode::new("private-reason").unwrap(),
    );
    let (_tx, mut rx) = tokio::sync::watch::channel(false);
    assert!(
        runner
            .run(&mut rx)
            .with_subscriber(tracing_subscriber::registry().with(layer))
            .await
            .is_err()
    );
    assert_eq!(
        counts(&provider, &exporter),
        BTreeMap::from([("retention_pass".into(), 1)])
    );
    provider.shutdown().unwrap();
}
struct NeverPublisher;
impl OutboxPublisher for NeverPublisher {
    fn publish<'a>(&'a self, _: &'a OutboxEnvelope) -> PublishFuture<'a> {
        unreachable!("closed storage cannot authorize publication")
    }
}
#[tokio::test(start_paused = true)]
async fn actual_outbox_failure_and_recovery_cycle_emit_local_spans_without_storage_authority() {
    use wdrr_scheduler_postgres::*;
    let (provider, exporter, layer) = sdk();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1/unused")
        .unwrap();
    pool.close().await;
    let outbox = OutboxRunner::new(
        PostgresOutboxDispatcher::new(pool.clone()),
        OutboxRunSettings::new(
            Duration::from_secs(60),
            Duration::from_secs(1),
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        )
        .unwrap(),
    );
    let (_tx, mut rx) = tokio::sync::watch::channel(false);
    let event = CompletionEvent {
        event_type: EventType::new("private-event").unwrap(),
        payload_version: NonZeroU16::new(1).unwrap(),
        body: b"private-body".to_vec(),
    };
    let cancellation = PostgresLeasedCancellationRecoveryRepository::new(pool.clone());
    let expiry = PostgresLeasedExpiryRepository::new(pool.clone());
    let handoff = PostgresHandoffRecoveryRepository::new(pool.clone());
    let unleased = PostgresExpiryRepository::new(pool.clone());
    let exhausted = PostgresExhaustedLeaseRecoveryRepository::new(pool.clone());
    let insufficient = PostgresInsufficientWindowRecoveryRepository::new(pool.clone());
    let started = PostgresStartedLeaseRecoveryRepository::new(pool);
    let recovery = RecoveryRunner {
        cancellation: &cancellation,
        leased_expiry: &expiry,
        handoff: &handoff,
        unleased_expiry: &unleased,
        exhausted: &exhausted,
        insufficient_window: &insufficient,
        started: &started,
        inputs: RecoveryInputs {
            cancellation_event: &event,
            leased_expiry_event: &event,
            unleased_expiry_event: &event,
            exhausted_event: &event,
            insufficient_window_event: &event,
            outbox_limits: OutboxLimits::new(32).unwrap(),
            retry_policy: RetryPolicy::new(2).unwrap(),
            started_retry_delay: Duration::from_secs(1),
        },
        settings: RecoveryRunSettings::new(
            NonZeroU16::new(1).unwrap(),
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap(),
    };
    async {
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                outbox.run(&NeverPublisher, &mut rx)
            )
            .await
            .is_err()
        );
        assert!(recovery.recover_once().await.is_err());
    }
    .with_subscriber(tracing_subscriber::registry().with(layer))
    .await;
    assert_eq!(
        counts(&provider, &exporter),
        BTreeMap::from([("outbox_dispatch".into(), 1), ("recovery_cycle".into(), 1)])
    );
    provider.shutdown().unwrap();
}
