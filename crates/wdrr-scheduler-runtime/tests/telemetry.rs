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
        _: ExecutionTiming,
        _: HandoffLimits,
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
