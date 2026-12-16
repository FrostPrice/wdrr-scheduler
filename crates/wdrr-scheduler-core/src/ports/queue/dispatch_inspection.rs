use crate::{
    EffectiveUserId, InspectionFuture, PartitionKey, PartitionMode, UserQueueSummary, UserRateScope,
};
use std::time::{Duration, SystemTime};

/// Observed blockers, not a priority order or an authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueDispatchBlock {
    PartitionInactive,
    QueueHeld,
    Empty,
    /// A lease blocks the head, including a later lease left by FIFO repair.
    HeadLeased,
    NotYetAvailable,
    BusinessDeadline,
    CancellationRequested,
    ProviderConcurrency,
    UnstartedCapacity,
    ProviderRate,
    UserRate,
    UserRatePolicyMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDispatchSnapshot {
    pub queue: UserQueueSummary,
    pub observed_at: SystemTime,
    pub partition_mode: PartitionMode,
    pub user_rate_scope: UserRateScope,
    pub provider_start_interval: Duration,
    /// Initial partition default, used before the shared row has an explicit update.
    pub user_start_interval: Duration,
    /// Stored shared interval; explicitly updated policy versions supersede the default.
    pub stored_user_start_interval: Option<Duration>,
    pub provider_next_slot_at: Option<SystemTime>,
    pub user_next_allowed_at: Option<SystemTime>,
    pub in_flight: u32,
    pub max_in_flight: u32,
    pub unstarted: u32,
    pub max_unstarted: u32,
    pub quantum: u64,
    pub max_deficit: u64,
    pub blockers: Vec<QueueDispatchBlock>,
}

/// One read-only statement snapshot of queue, partition, head, and shared rate
/// state. No blockers does not establish cursor order, coordinator authority,
/// sufficient execution budget, or permission to claim or start a provider call.
pub trait QueueDispatchInspectionRepository: Send + Sync {
    fn queue_dispatch<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<QueueDispatchSnapshot>>;
}
