use crate::{
    EffectiveUserId, InspectionFuture, JobCost, JobId, PartitionKey, StoredJobState, WorkerId,
};
use std::time::SystemTime;

/// Lease metadata for diagnosis, without the token that authorizes mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobLeaseSummary {
    pub worker: WorkerId,
    pub expires_at: SystemTime,
    pub handoff_expires_at: SystemTime,
    pub max_expires_at: Option<SystemTime>,
    pub attempt_started_at: Option<SystemTime>,
}

/// A committed lifecycle snapshot. It does not authorize execution or repair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSummary {
    pub id: JobId,
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub sequence: u64,
    pub cost: JobCost,
    pub state: StoredJobState,
    pub admitted_at: SystemTime,
    pub ready_at: SystemTime,
    pub expires_at: SystemTime,
    pub attempt_count: u32,
    /// Zero before any versioned lifecycle transition has committed.
    pub transition_version: u64,
    pub cancellation_requested: bool,
    pub is_queue_head: bool,
    /// An expired lease remains present until a durable transition releases it.
    pub lease: Option<JobLeaseSummary>,
}

/// Application-authorized point reads; no payload, original identity, or token.
pub trait JobInspectionRepository: Send + Sync {
    fn job<'a>(&'a self, id: &'a JobId) -> InspectionFuture<'a, Option<JobSummary>>;
}
