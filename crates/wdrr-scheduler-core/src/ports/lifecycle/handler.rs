use std::future::Future;
use std::pin::Pin;

use crate::{ErrorCode, StartedAttempt};

/// The result of one application-provided external attempt.
///
/// This is not a durable job transition. The scheduler must recheck the job's
/// current lease token, deadline, and lifecycle state before recording any
/// outcome or choosing whether a retry is allowed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandlerOutcome {
    Succeeded,
    Retryable { code: ErrorCode },
    TerminalFailure { code: ErrorCode },
}

/// Runtime-neutral future returned by an application handler.
pub type HandlerFuture<'a> = Pin<Box<dyn Future<Output = HandlerOutcome> + Send + 'a>>;

/// Application-owned execution behind the scheduler's worker boundary.
///
/// Configure provider-client timeouts and interpret their errors here, then
/// report a generic outcome. The worker's separate outer handler budget limits
/// how long it awaits this future; it does not classify provider timeouts.
///
/// A worker must durably mark attempt start before constructing its
/// `StartedAttempt` and invoking this method, then complete through a fenced
/// repository transition after it returns. Calls may be repeated after an
/// uncertain failure; use the stable job ID as a
/// provider idempotency key where the provider supports one. Implementations
/// must not assume they run inside a PostgreSQL transaction.
pub trait JobHandler: Send + Sync {
    fn execute<'a>(&'a self, attempt: &'a StartedAttempt) -> HandlerFuture<'a>;
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, SystemTime};

    use crate::{
        ApplicationReferenceId, ClaimedJob, EffectiveUserId, JobCost, JobId, JobPayload,
        LeaseToken, NamespaceId, NewJob, PartitionKey, ProviderId, TenantId, WorkerId,
    };

    use super::*;

    struct SuccessfulHandler;

    impl JobHandler for SuccessfulHandler {
        fn execute<'a>(&'a self, _: &'a StartedAttempt) -> HandlerFuture<'a> {
            Box::pin(async { HandlerOutcome::Succeeded })
        }
    }

    fn claimed_job() -> ClaimedJob {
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
                expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000),
            },
            worker: WorkerId::new("worker-1").unwrap(),
            lease_token: LeaseToken::new("lease-1").unwrap(),
            lease_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000),
            handoff_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(3_000_000_000),
            previous_attempts: 0,
        }
    }

    #[test]
    fn handler_is_object_safe_and_returns_an_attempt_result() {
        let handler: &dyn JobHandler = &SuccessfulHandler;
        let attempt = StartedAttempt::from_committed_start(claimed_job()).unwrap();
        let mut future = handler.execute(&attempt);
        let mut context = Context::from_waker(Waker::noop());

        assert_eq!(
            future.as_mut().poll(&mut context),
            Poll::Ready(HandlerOutcome::Succeeded)
        );
    }
}
