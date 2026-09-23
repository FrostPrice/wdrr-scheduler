use std::num::NonZeroU16;
use std::time::SystemTime;

use crate::{
    ApplicationReferenceId, EffectiveUserId, ErrorCode, JobCost, JobId, LeaseToken, OriginalUserId,
    PartitionKey, PayloadReferenceId, WorkerId,
};

/// Versioned input owned by the application, not interpreted by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobPayload {
    Inline {
        version: NonZeroU16,
        bytes: Vec<u8>,
    },
    Reference {
        version: NonZeroU16,
        key: PayloadReferenceId,
    },
}

/// Input to a future idempotent admission operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewJob {
    pub id: JobId,
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub original_user: Option<OriginalUserId>,
    pub application_reference: ApplicationReferenceId,
    pub cost: JobCost,
    pub payload: JobPayload,
    pub expires_at: SystemTime,
}

/// A durable lease created by the claim transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    pub job: NewJob,
    pub worker: WorkerId,
    pub lease_token: LeaseToken,
    pub lease_expires_at: SystemTime,
    pub attempt_count: u32,
}

/// Handler outcome; retry decisions remain subject to durable policy and deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    Succeeded,
    Retryable { code: ErrorCode },
    TerminalFailure { code: ErrorCode },
    AlreadyCompleted,
    Expired,
}
