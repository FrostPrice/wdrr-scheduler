//! Worker operations and adapters.

mod backoff;
mod execution;

pub use backoff::{BackoffDecisions, RetryJitterSource};
pub use execution::{ClaimExecutionError, ClaimExecutionOutcome, ClaimWorker, WorkerDecisions};
