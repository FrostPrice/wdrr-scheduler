use crate::{CoordinatorId, InspectionFuture, PartitionKey, PartitionSummary};
use std::time::{Duration, SystemTime};

/// Persisted lease observation, never authority for this caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorStatus {
    Unowned,
    Live,
    Expired,
}

/// Combined stored partition gates; queue-local and caller-local gates are not
/// checked. An empty list does not authorize or guarantee a claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionDispatchBlock {
    Paused,
    NoPendingWork,
    ProviderConcurrency,
    UnstartedCapacity,
    ProviderRate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionHealth {
    pub partition: PartitionSummary,
    pub observed_at: SystemTime,
    pub coordinator_owner: Option<CoordinatorId>,
    pub coordinator_status: CoordinatorStatus,
    pub provider_start_interval: Duration,
    pub provider_next_slot_at: Option<SystemTime>,
    pub provider_rate_version: u64,
    pub provider_concurrency_version: u64,
    pub unstarted_capacity_version: u64,
    pub dispatch_blockers: Vec<PartitionDispatchBlock>,
}

/// One read-only statement snapshot of stored policy, counts, and coordinator.
/// This does not scan or reconcile jobs, certify drain completion, or establish
/// a caller's fence. Applications authorize access to these observations.
pub trait PartitionHealthInspectionRepository: Send + Sync {
    fn partition_health<'a>(
        &'a self,
        partition: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionHealth>>;
}
