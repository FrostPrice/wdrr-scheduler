//! Orchestration of durable scheduler adapters.
//!
//! Enable the optional `tracing` feature for fixed-name async operation spans.
//! Spans omit application arguments, identities, payloads and error bodies.
//! Applications own subscriber/exporter installation; no global subscriber is set.

mod audit_reporting;
mod backoff;
mod dispatch;
mod outbox;
mod partition_pool;
mod partition_runner;
mod recovery_runner;
mod worker;

pub use audit_reporting::{
    AuditDeliveryOutcome, AuditReporter, AuditReportingError, AuditReportingSettings,
    AuditReportingStep,
};
pub use backoff::{BackoffDecisions, RetryJitterSource};
pub use dispatch::{DispatchError, DispatchOutcome, PartitionDispatch};
pub use outbox::{OutboxRunError, OutboxRunSettings, OutboxRunner};
pub use partition_pool::{PartitionPool, PartitionPoolError};
pub use partition_runner::{
    LeaseTokenSource, PartitionRunError, PartitionRunSettings, PartitionRunner,
};
pub use recovery_runner::{RecoveryInputs, RecoveryRunError, RecoveryRunSettings, RecoveryRunner};
pub use worker::{ClaimExecutionError, ClaimExecutionOutcome, ClaimWorker, WorkerDecisions};

mod retention;
pub use retention::{RetentionRunError, RetentionRunSettings, RetentionRunner};

mod wake_hints;
pub use wake_hints::PartitionWakeHints;

#[cfg(feature = "telemetry")]
mod telemetry;
#[cfg(feature = "telemetry")]
pub use telemetry::{HistogramBoundsError, RuntimeHistogramBounds, RuntimeMetricsLayer};
