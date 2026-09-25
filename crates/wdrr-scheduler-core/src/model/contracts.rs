use std::error::Error;
use std::fmt::{self, Display};
use std::num::{NonZeroU16, NonZeroU32};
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

/// A durable lease created by the claim transaction, before attempt start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    pub job: NewJob,
    pub worker: WorkerId,
    pub lease_token: LeaseToken,
    pub lease_expires_at: SystemTime,
    pub handoff_expires_at: SystemTime,
    /// Attempts already durably started before this claim; zero on first claim.
    pub previous_attempts: u32,
}

/// Handler input for an attempt whose fenced start transaction has committed.
///
/// This value does not itself mark an attempt, charge a rate slot, or prove
/// that an external call happened. A repository may create it only after the
/// current lease token and both rate slots were committed at attempt start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedAttempt {
    claim: ClaimedJob,
    attempt_number: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStartContractError {
    AttemptCountExhausted,
}

impl Display for AttemptStartContractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AttemptCountExhausted => f.write_str("attempt count cannot advance"),
        }
    }
}

impl Error for AttemptStartContractError {}

impl StartedAttempt {
    /// Wraps a claim after a successful fenced attempt-start commit.
    ///
    /// The caller must verify the durable marker first; this pure constructor
    /// cannot inspect PostgreSQL or authorize an external call by itself.
    pub fn from_committed_start(claim: ClaimedJob) -> Result<Self, AttemptStartContractError> {
        let next = claim
            .previous_attempts
            .checked_add(1)
            .ok_or(AttemptStartContractError::AttemptCountExhausted)?;
        if next > i32::MAX as u32 {
            return Err(AttemptStartContractError::AttemptCountExhausted);
        }
        let attempt_number = NonZeroU32::new(next).expect("incremented attempt is positive");
        Ok(Self {
            claim,
            attempt_number,
        })
    }

    pub fn claim(&self) -> &ClaimedJob {
        &self.claim
    }

    pub fn attempt_number(&self) -> NonZeroU32 {
        self.attempt_number
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobCost, NamespaceId, ProviderId, TenantId};

    fn claim(previous_attempts: u32) -> ClaimedJob {
        ClaimedJob {
            job: NewJob {
                id: JobId::new("job-1").unwrap(),
                partition: PartitionKey::new(
                    NamespaceId::new("sample").unwrap(),
                    TenantId::new("tenant-1").unwrap(),
                    ProviderId::new("provider-1").unwrap(),
                ),
                effective_user: EffectiveUserId::new("user-1").unwrap(),
                original_user: None,
                application_reference: ApplicationReferenceId::new("request-1").unwrap(),
                cost: JobCost::new(1).unwrap(),
                payload: JobPayload::Inline {
                    version: NonZeroU16::new(1).unwrap(),
                    bytes: vec![],
                },
                expires_at: SystemTime::UNIX_EPOCH,
            },
            worker: WorkerId::new("worker-1").unwrap(),
            lease_token: LeaseToken::new("lease-1").unwrap(),
            lease_expires_at: SystemTime::UNIX_EPOCH,
            handoff_expires_at: SystemTime::UNIX_EPOCH,
            previous_attempts,
        }
    }

    #[test]
    fn claim_does_not_advance_attempt_count() {
        let first = claim(0);
        assert_eq!(first.previous_attempts, 0);
        let started = StartedAttempt::from_committed_start(first).unwrap();
        assert_eq!(started.attempt_number().get(), 1);
        assert_eq!(started.claim().previous_attempts, 0);

        let retry = StartedAttempt::from_committed_start(claim(2)).unwrap();
        assert_eq!(retry.attempt_number().get(), 3);
    }

    #[test]
    fn attempt_number_cannot_exceed_database_integer() {
        assert_eq!(
            StartedAttempt::from_committed_start(claim(i32::MAX as u32 - 1))
                .unwrap()
                .attempt_number()
                .get(),
            i32::MAX as u32
        );
        assert_eq!(
            StartedAttempt::from_committed_start(claim(i32::MAX as u32)),
            Err(AttemptStartContractError::AttemptCountExhausted)
        );
        assert_eq!(
            StartedAttempt::from_committed_start(claim(u32::MAX)),
            Err(AttemptStartContractError::AttemptCountExhausted)
        );
    }
}
