//! Orchestration of durable scheduler adapters.
//!
//! Enable the optional `tracing` feature for fixed-name async operation spans.
//! Spans omit application arguments, identities, payloads and error bodies.
//! Applications own subscriber/exporter installation; no global subscriber is set.

mod audit_reporting;
mod outbox;
mod partition;
mod polling;
mod recovery_runner;
mod retention;
#[cfg(feature = "telemetry")]
mod telemetry;
mod worker;

pub use audit_reporting::{
    AuditDeliveryOutcome, AuditReporter, AuditReportingError, AuditReportingSettings,
    AuditReportingStep,
};
pub use outbox::{OutboxRunError, OutboxRunSettings, OutboxRunner};
pub use partition::{
    DispatchError, DispatchOutcome, LeaseTokenSource, PartitionDispatch, PartitionPool,
    PartitionPoolError, PartitionRunError, PartitionRunSettings, PartitionRunner,
    PartitionWakeHints,
};
pub use recovery_runner::{RecoveryInputs, RecoveryRunError, RecoveryRunSettings, RecoveryRunner};
pub use worker::{
    BackoffDecisions, ClaimExecutionError, ClaimExecutionOutcome, ClaimWorker, RetryJitterSource,
    WorkerDecisions,
};

pub use retention::{RetentionRunError, RetentionRunSettings, RetentionRunner};

#[cfg(feature = "telemetry")]
pub use telemetry::{HistogramBoundsError, RuntimeHistogramBounds, RuntimeMetricsLayer};
