//! Orchestration of durable scheduler adapters.

mod dispatch;
mod outbox;
mod partition_pool;
mod partition_runner;
mod recovery_runner;
mod worker;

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
