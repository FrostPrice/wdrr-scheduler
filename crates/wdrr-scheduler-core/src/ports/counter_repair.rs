use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{ActorId, ErrorCode, PartitionKey, ReconciliationLimit};

/// An authorized, audited request to recount one partition under its lock.
#[derive(Debug, Clone)]
pub struct PartitionCounterRepairCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub limit: ReconciliationLimit,
}

/// An authorized, audited request to recount global pending capacity.
#[derive(Debug, Clone)]
pub struct GlobalCapacityRepairCommand {
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub limit: ReconciliationLimit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionCounterValues {
    pub pending: u64,
    pub in_flight: u32,
    pub unstarted: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CounterRepairOutcome<T> {
    Repaired {
        previous: T,
        corrected: T,
    },
    AlreadyCorrect,
    /// More active jobs exist than the verification budget allows.
    Incomplete,
    /// Exact job counts exceed the current scope's configured limits.
    ExceedsLimits,
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterRepairError {
    InconsistentState,
    Unavailable,
}

impl fmt::Display for CounterRepairError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InconsistentState => f.write_str("scheduler counter repair found invalid state"),
            Self::Unavailable => f.write_str("scheduler counter repair unavailable"),
        }
    }
}
impl Error for CounterRepairError {}

pub type CounterRepairFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<CounterRepairOutcome<T>, CounterRepairError>> + Send + 'a>>;

/// Recounts pending and lease counters from authoritative jobs. A prior
/// read-only reconciliation report is never used as repair input.
/// The application authorizes the actor before calling this port.
pub trait PartitionCounterRepairRepository: Send + Sync {
    fn repair_partition_counters<'a>(
        &'a self,
        command: &'a PartitionCounterRepairCommand,
    ) -> CounterRepairFuture<'a, PartitionCounterValues>;
}

/// Recounts global pending capacity while excluding normal pending-count
/// writers. Policy limits and job state are preserved.
pub trait GlobalCapacityRepairRepository: Send + Sync {
    fn repair_global_capacity<'a>(
        &'a self,
        command: &'a GlobalCapacityRepairCommand,
    ) -> CounterRepairFuture<'a, u64>;
}
