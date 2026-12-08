use crate::{EligibilityLimit, InspectionFuture, PartitionKey};
use std::time::SystemTime;

/// A bounded database-time observation, never a claim or execution authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionWakeHint {
    pub observed_at: SystemTime,
    /// Classified active queues; excludes the incompleteness lookahead.
    pub sampled_count: u16,
    pub complete: bool,
    /// Minimum timed opportunity in a complete sample. None for incomplete,
    /// empty or non-timed blocked samples. Never earlier than observed_at.
    /// Normal polling must continue even when this is far in the future.
    pub next_timed_opportunity_at: Option<SystemTime>,
}
/// Read-only, bounded advice about readiness and shared start slots. Periodic
/// authoritative dispatch remains required; a hint cannot select or claim a job.
pub trait PartitionWakeInspectionRepository: Send + Sync {
    fn partition_wake_hint<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionWakeHint>>;
}
