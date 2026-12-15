//! Application-owned telemetry composition; no real jobs, database or provider.
use opentelemetry::{KeyValue, metrics::MeterProvider, trace::TracerProvider};
use opentelemetry_otlp::{Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider},
    trace::{BatchConfigBuilder, BatchSpanProcessor, SdkTracerProvider},
};
use std::{error::Error, num::NonZeroU16, time::Duration};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::{filter::filter_fn, prelude::*};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::*;

type Failure = Box<dyn Error + Send + Sync>;
const EXPORT_TIMEOUT: Duration = Duration::from_secs(2);
const COLLECTION_INTERVAL: Duration = Duration::from_secs(60);
fn failed(message: &'static str) -> Failure {
    std::io::Error::other(message).into()
}
fn resource() -> Resource {
    Resource::builder_empty()
        .with_attributes([
            KeyValue::new("service.name", "wdrr-scheduler-demo"),
            KeyValue::new("service.instance.id", "example-instance"),
            KeyValue::new("deployment.environment.name", "example"),
        ])
        .build()
}
fn providers(endpoint: Option<&str>) -> Result<(SdkMeterProvider, SdkTracerProvider), Failure> {
    let metrics = SdkMeterProvider::builder().with_resource(resource());
    let traces = SdkTracerProvider::builder().with_resource(resource());
    match endpoint {
        None => Ok((
            metrics
                .with_reader(
                    PeriodicReader::builder(opentelemetry_stdout::MetricExporter::default())
                        .with_interval(COLLECTION_INTERVAL)
                        .build(),
                )
                .build(),
            traces
                .with_simple_exporter(opentelemetry_stdout::SpanExporter::default())
                .build(),
        )),
        Some(endpoint) => {
            let endpoint = endpoint.trim_end_matches('/');
            let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(format!("{endpoint}/v1/metrics"))
                .with_timeout(EXPORT_TIMEOUT)
                .with_retry_policy(opentelemetry_otlp::RetryPolicy::disabled())
                .build()
                .map_err(|_| failed("cannot build OTLP metrics exporter"))?;
            let span_exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(format!("{endpoint}/v1/traces"))
                .with_timeout(EXPORT_TIMEOUT)
                .with_retry_policy(opentelemetry_otlp::RetryPolicy::disabled())
                .build()
                .map_err(|_| failed("cannot build OTLP trace exporter"))?;
            let processor = BatchSpanProcessor::builder(span_exporter)
                .with_batch_config(
                    BatchConfigBuilder::default()
                        .with_max_queue_size(64)
                        .with_max_export_batch_size(16)
                        .with_scheduled_delay(COLLECTION_INTERVAL)
                        .build(),
                )
                .build();
            Ok((
                metrics
                    .with_reader(
                        PeriodicReader::builder(metric_exporter)
                            .with_interval(COLLECTION_INTERVAL)
                            .build(),
                    )
                    .build(),
                traces.with_span_processor(processor).build(),
            ))
        }
    }
}
struct IdlePorts(u8);
impl CoordinatorRepository for IdlePorts {
    fn acquire<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: Duration,
    ) -> CoordinatorFuture<'a> {
        Box::pin(async move {
            if self.0 == 1 {
                Err(CoordinatorError::Unavailable)
            } else {
                Ok(None)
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
        unreachable!("demo never owns a lease")
    }
}
impl RingPreparationRepository for IdlePorts {
    fn prepare<'a>(
        &'a self,
        _: &'a PartitionKey,
        _: &'a CoordinatorId,
        _: SchedulerFence,
        _: NonZeroU16,
        _: ExecutionTiming,
        _: HandoffLimits,
    ) -> RingPreparationFuture<'a> {
        unreachable!("demo never owns a lease")
    }
}
impl ClaimRepository for IdlePorts {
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
        unreachable!("demo cannot claim")
    }
}
async fn demonstrate() -> Result<(), Failure> {
    let partition = PartitionKey::new(
        NamespaceId::new("sample")?,
        TenantId::new("tenant")?,
        ProviderId::new("provider")?,
    );
    let owner = CoordinatorId::new("demo-owner")?;
    let worker = WorkerId::new("demo-worker")?;
    let timing = ExecutionTiming::new(
        Duration::from_millis(10),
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
    for ordinal in 0..3 {
        let ports = IdlePorts(ordinal);
        let result = PartitionDispatch {
            coordinator: &ports,
            ring: &ports,
            claim: &ports,
            partition: &partition,
            owner: &owner,
            coordinator_lease: Duration::from_secs(10),
            visit_budget: NonZeroU16::new(1).unwrap(),
            timing,
            handoff,
        }
        .dispatch_once(&worker, &LeaseToken::new(format!("demo-token-{ordinal}"))?)
        .await;
        match (ordinal, result) {
            (1, Err(DispatchError::Coordinator(CoordinatorError::Unavailable))) => {}
            (_, Ok(DispatchOutcome::CoordinatorUnavailable)) => {}
            _ => return Err(failed("unexpected synthetic dispatch result")),
        }
    }
    Ok(())
}
fn main() -> Result<(), Failure> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let endpoint = match arguments.as_slice() {
        [mode] if mode == "--stdout" => None,
        [mode, endpoint]
            if mode == "--otlp"
                && (endpoint.starts_with("http://") || endpoint.starts_with("https://")) =>
        {
            Some(endpoint.as_str())
        }
        _ => {
            return Err(failed(
                "usage: runtime_telemetry --stdout | --otlp <collector-http-base-url>",
            ));
        }
    };
    let (metrics, traces) = providers(endpoint)?;
    let layer = RuntimeMetricsLayer::new(
        &metrics.meter("wdrr.scheduler.runtime"),
        RuntimeHistogramBounds::new(vec![0.001, 0.01, 0.1, 1.0])?,
    );
    let trace_layer = tracing_opentelemetry::layer()
        .with_tracer(traces.tracer("wdrr.scheduler.runtime"))
        .with_threads(false)
        .with_tracked_inactivity(false)
        .with_location(false)
        .with_target(false)
        .with_level(false)
        .with_filter(filter_fn(|metadata| {
            metadata.target().starts_with("wdrr_scheduler_runtime::")
        }));
    let subscriber = tracing_subscriber::registry().with(layer).with(trace_layer);
    let runtime = tokio::runtime::Runtime::new()?;
    let outcome = runtime.block_on(demonstrate().with_subscriber(subscriber));
    drop(runtime);
    // Application-owned synchronous teardown, after runner futures have drained.
    // Collect all flush/shutdown results even if an earlier exporter failed.
    let metric_flush = metrics.force_flush();
    let trace_flush = traces.force_flush();
    let metric_stop = metrics.shutdown();
    let trace_stop = traces.shutdown();
    outcome?;
    if metric_flush.is_err() || trace_flush.is_err() || metric_stop.is_err() || trace_stop.is_err()
    {
        return Err(failed("telemetry flush or shutdown failed"));
    }
    println!("Synthetic dispatches completed: 3; no jobs claimed or provider calls made.");
    Ok(())
}
