use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;

use crate::{ErrorCode, NewJob};

/// The result of an admission transaction that has committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionOutcome {
    /// A new FIFO position and its capacity charge were committed once.
    Accepted,
    /// The same immutable input was already admitted under this job ID.
    AlreadyPresent,
}

/// Sanitized admission errors. `Unavailable` may have an uncertain commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionError {
    /// A retained job ID exists with different immutable admission input.
    ConflictingJobId,
    /// The business deadline has passed according to PostgreSQL server time.
    Expired,
    /// A configured pending-capacity limit prevented admission.
    CapacityExceeded,
    /// A configuration or application policy rejected the new job.
    Rejected { code: ErrorCode },
    /// The caller did not receive a definitive result; retry the same job ID.
    Unavailable { code: ErrorCode },
}

impl Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConflictingJobId => f.write_str("job ID conflicts with existing admission"),
            Self::Expired => f.write_str("job deadline has passed"),
            Self::CapacityExceeded => f.write_str("scheduler pending capacity exceeded"),
            Self::Rejected { .. } => f.write_str("job admission rejected"),
            Self::Unavailable { .. } => f.write_str("job admission unavailable"),
        }
    }
}

impl Error for AdmissionError {}

/// Runtime-neutral future returned by a durable admission repository.
pub type AdmissionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AdmissionOutcome, AdmissionError>> + Send + 'a>>;

/// Atomically admits a job into its provider/user FIFO.
///
/// A successful return means the PostgreSQL transaction committed. A retry
/// with the same retained job ID and identical immutable `NewJob` fields
/// returns `AlreadyPresent` without allocating a second FIFO position or
/// charging capacity again; a changed input returns `ConflictingJobId`.
/// Existing admission is checked before current policy and deadline checks.
/// New admissions validate those checks using PostgreSQL server time and
/// authoritative state. The implementation must not contact Redis or publish
/// an event while its transaction is open. A connection failure near commit
/// can produce `Unavailable` even if admission committed; retry the same job
/// ID to resolve the outcome.
pub trait AdmissionRepository: Send + Sync {
    fn admit<'a>(&'a self, job: &'a NewJob) -> AdmissionFuture<'a>;
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;
    use std::task::{Context, Poll, Waker};
    use std::time::SystemTime;

    use super::*;
    use crate::{
        ApplicationReferenceId, EffectiveUserId, JobCost, JobId, JobPayload, NamespaceId,
        PartitionKey, ProviderId, TenantId,
    };

    struct ExistingAdmission;

    impl AdmissionRepository for ExistingAdmission {
        fn admit<'a>(&'a self, _: &'a NewJob) -> AdmissionFuture<'a> {
            Box::pin(async { Ok(AdmissionOutcome::AlreadyPresent) })
        }
    }

    #[test]
    fn admission_port_is_object_safe() {
        let repository: &dyn AdmissionRepository = &ExistingAdmission;
        let job = NewJob {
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
                bytes: vec![1],
            },
            expires_at: SystemTime::UNIX_EPOCH,
        };
        let mut future = repository.admit(&job);
        let mut context = Context::from_waker(Waker::noop());

        assert_eq!(
            future.as_mut().poll(&mut context),
            Poll::Ready(Ok(AdmissionOutcome::AlreadyPresent))
        );
    }

    #[test]
    fn errors_do_not_format_application_or_storage_codes() {
        let code = ErrorCode::new("internal-code").unwrap();
        let error = AdmissionError::Unavailable { code };
        assert_eq!(error.to_string(), "job admission unavailable");
    }
}
