use std::{
    num::NonZeroU16,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::{Duration, SystemTime},
};
use wdrr_scheduler_core::*;
use wdrr_scheduler_runtime::{BackoffDecisions, RetryJitterSource, WorkerDecisions};

struct Samples(AtomicU64, AtomicUsize);
impl RetryJitterSource for Samples {
    fn next_jitter(&self) -> u64 {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.fetch_xor(u64::MAX, Ordering::SeqCst)
    }
}
struct Events;
impl WorkerDecisions for Events {
    fn success_event(&self, _: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        Err(ErrorCode::new("success-encoding-error").unwrap())
    }
    fn failure_event(
        &self,
        _: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Err(code.clone())
    }
    fn cancellation_event(
        &self,
        _: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        Err(code.clone())
    }
    fn retry_delay(&self, _: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        panic!("wrapped retry callback must be replaced")
    }
}
fn attempt() -> StartedAttempt {
    StartedAttempt::from_committed_start(ClaimedJob {
        job: NewJob {
            id: JobId::new("job").unwrap(),
            partition: PartitionKey::new(
                NamespaceId::new("sample").unwrap(),
                TenantId::new("tenant").unwrap(),
                ProviderId::new("provider").unwrap(),
            ),
            effective_user: EffectiveUserId::new("user").unwrap(),
            original_user: None,
            application_reference: ApplicationReferenceId::new("request").unwrap(),
            cost: JobCost::new(1).unwrap(),
            payload: JobPayload::Inline {
                version: NonZeroU16::new(1).unwrap(),
                bytes: vec![],
            },
            expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(3600),
        },
        worker: WorkerId::new("worker").unwrap(),
        lease_token: LeaseToken::new("lease").unwrap(),
        lease_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(30),
        handoff_expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(2),
        previous_attempts: 2,
    })
    .unwrap()
}

#[test]
fn adapter_preserves_event_errors_and_samples_only_for_retry_delay() {
    let jitter = Samples(AtomicU64::new(0), AtomicUsize::new(0));
    let decisions = BackoffDecisions {
        events: &Events,
        backoff: RetryBackoff::new(Duration::from_micros(2), Duration::from_micros(10)).unwrap(),
        jitter: &jitter,
    };
    let attempt = attempt();
    let code = ErrorCode::new("reported-failure").unwrap();
    assert_eq!(
        decisions.success_event(&attempt).err().unwrap().as_str(),
        "success-encoding-error"
    );
    assert_eq!(
        decisions.failure_event(&attempt, &code).err(),
        Some(code.clone())
    );
    assert_eq!(
        decisions.cancellation_event(&attempt, &code).err(),
        Some(code.clone())
    );
    assert_eq!(jitter.1.load(Ordering::SeqCst), 0);
    assert_eq!(
        decisions.retry_delay(&attempt, &code).unwrap(),
        Duration::from_micros(4)
    );
    assert_eq!(
        decisions.retry_delay(&attempt, &code).unwrap(),
        Duration::from_micros(8)
    );
    assert_eq!(jitter.1.load(Ordering::SeqCst), 2);
}
