//! Application-installed OpenTelemetry metrics over fixed runtime span lifetimes.
use opentelemetry::{
    KeyValue,
    metrics::{Histogram, Meter},
};
use std::{error::Error, fmt, time::Instant};
use tracing::{
    Subscriber,
    span::{Attributes, Id},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

/// Explicit histogram boundaries in seconds, never an application SLO/default.
#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeHistogramBounds(Vec<f64>);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistogramBoundsError;
impl fmt::Display for HistogramBoundsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("runtime histogram requires 1 to 32 finite positive increasing boundaries")
    }
}
impl Error for HistogramBoundsError {}
impl RuntimeHistogramBounds {
    pub const MAX_BOUNDARIES: usize = 32;
    pub fn new(seconds: Vec<f64>) -> Result<Self, HistogramBoundsError> {
        if seconds.is_empty()
            || seconds.len() > Self::MAX_BOUNDARIES
            || seconds.iter().any(|v| !v.is_finite() || *v <= 0.0)
            || seconds.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(HistogramBoundsError);
        }
        Ok(Self(seconds))
    }
    pub fn seconds(&self) -> &[f64] {
        &self.0
    }
}
#[derive(Clone, Copy)]
enum Operation {
    Dispatch,
    Worker,
    Handler,
    Recovery,
    Outbox,
    Retention,
}
impl Operation {
    fn from_metadata(metadata: &tracing::Metadata<'_>) -> Option<Self> {
        match (metadata.target(), metadata.name()) {
            ("wdrr_scheduler_runtime::dispatch", "wdrr.partition.dispatch") => Some(Self::Dispatch),
            ("wdrr_scheduler_runtime::worker", "wdrr.worker.execute") => Some(Self::Worker),
            ("wdrr_scheduler_runtime::worker", "wdrr.worker.handler") => Some(Self::Handler),
            ("wdrr_scheduler_runtime::recovery_runner", "wdrr.recovery.cycle") => {
                Some(Self::Recovery)
            }
            ("wdrr_scheduler_runtime::outbox", "wdrr.outbox.dispatch") => Some(Self::Outbox),
            ("wdrr_scheduler_runtime::retention", "wdrr.retention.pass") => Some(Self::Retention),
            _ => None,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Dispatch => "partition_dispatch",
            Self::Worker => "worker_execute",
            Self::Handler => "handler",
            Self::Recovery => "recovery_cycle",
            Self::Outbox => "outbox_dispatch",
            Self::Retention => "retention_pass",
        }
    }
}
struct Began {
    operation: Operation,
    at: Instant,
}
/// No subscriber/provider/exporter is installed by this layer.
///
/// Measures closed span elapsed lifetimes, including awaits, errors/timeouts and
/// dropped futures. Not durable successes, provider transport latency or liveness.
/// Records only six fixed operation labels; never reads span fields or events.
/// SDK resource, aggregation, export and shutdown choices belong to applications.
/// Install once per subscriber; other span consumers can delay final close.
///
/// ```
/// use opentelemetry::metrics::Meter;
/// use tracing_subscriber::prelude::*;
/// use wdrr_scheduler_runtime::{RuntimeHistogramBounds, RuntimeMetricsLayer};
/// # fn compose(meter: Meter) -> Result<(), Box<dyn std::error::Error>> {
/// let bounds = RuntimeHistogramBounds::new(vec![0.001, 0.01, 0.1, 1.0])?;
/// let subscriber = tracing_subscriber::registry().with(RuntimeMetricsLayer::new(&meter, bounds));
/// // Attach this subscriber to application-owned futures. No library global.
/// # let _ = subscriber;
/// # Ok(())
/// # }
/// ```
pub struct RuntimeMetricsLayer {
    duration: Histogram<f64>,
}
impl RuntimeMetricsLayer {
    pub const DURATION_METRIC: &'static str = "wdrr.runtime.span.duration";
    pub fn new(meter: &Meter, bounds: RuntimeHistogramBounds) -> Self {
        Self { duration: meter.f64_histogram(Self::DURATION_METRIC)
            .with_description("Local runtime span elapsed lifetime, including dropped and error futures; not durable results or provider latency")
            .with_unit("s").with_boundaries(bounds.0).build() }
    }
}
impl<S> Layer<S> for RuntimeMetricsLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let Some(operation) = Operation::from_metadata(attributes.metadata()) else {
            return;
        };
        if let Some(span) = context.span(id) {
            let mut extensions = span.extensions_mut();
            // Install once per subscriber. Duplicate installation must not
            // turn local telemetry misconfiguration into a runtime panic.
            if extensions.get_mut::<Began>().is_none() {
                extensions.insert(Began {
                    operation,
                    at: Instant::now(),
                });
            }
        }
    }
    fn on_close(&self, id: Id, context: Context<'_, S>) {
        let began = context
            .span(&id)
            .and_then(|span| span.extensions_mut().remove::<Began>());
        if let Some(began) = began {
            self.duration.record(
                began.at.elapsed().as_secs_f64(),
                &[KeyValue::new("operation", began.operation.name())],
            );
        }
    }
}
