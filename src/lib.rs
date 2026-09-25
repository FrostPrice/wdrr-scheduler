//! Shared contracts for a durable weighted deficit round-robin scheduler.
//!
//! This crate contains core contracts, pure WDRR credit decisions, and a
//! PostgreSQL admission adapter. It does not yet claim or execute jobs.

mod admission;
mod config;
mod contracts;
mod fence;
mod handler;
mod handoff;
mod identifiers;
mod inspection;
mod outbox;
mod postgres;
mod postgres_inspection;
mod provider;
mod rate;
mod retry;
mod timing;
mod wdrr;

pub use admission::{AdmissionError, AdmissionFuture, AdmissionOutcome, AdmissionRepository};
pub use config::{
    ConfigError, JobCost, Quantum, SchedulerConfig, UserRateScope, WdrConfig, Weight,
};
pub use contracts::{
    AttemptStartContractError, ClaimedJob, JobOutcome, JobPayload, NewJob, StartedAttempt,
};
pub use fence::{FenceError, SchedulerFence};
pub use handler::{HandlerFuture, HandlerOutcome, JobHandler};
pub use handoff::{HandoffLimits, HandoffLimitsError};
pub use identifiers::{
    ApplicationReferenceId, DeliveryId, EffectiveUserId, ErrorCode, EventType, IdentifierError,
    JobId, LeaseToken, MAX_IDENTIFIER_BYTES, NamespaceId, OriginalUserId, PartitionKey,
    PayloadReferenceId, ProviderId, TenantId, UserRateKey, WorkerId,
};
pub use inspection::{
    HeadJobSummary, InspectionError, InspectionFuture, InspectionPage, InspectionPageError,
    InspectionRepository, PartitionMode, PartitionSummary, StoredJobState, UserQueueSummary,
};
pub use outbox::{
    OutboxEnvelope, OutboxLimitError, OutboxLimits, OutboxPublisher, PublishError, PublishFuture,
    TransitionVersion, TransitionVersionError,
};
pub use postgres::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use postgres_inspection::PostgresInspectionRepository;
pub use provider::ProviderLimits;
pub use rate::UserRateLimit;
pub use retry::{RetryPolicy, RetryPolicyError};
pub use timing::{ExecutionTiming, ExecutionTimingError};
pub use wdrr::{CreditDecision, CursorMove, QueueReadiness, WdrCredit, WdrDecisionError};
