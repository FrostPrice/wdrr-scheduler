use std::time::Duration;

use wdrr_scheduler_core::{CompletionEvent, ErrorCode, RetryBackoff, StartedAttempt};

use crate::WorkerDecisions;

/// Application-owned jitter fractions. Implementations must be quick,
/// nonblocking and thread safe, and must not panic. No default RNG is selected.
pub trait RetryJitterSource: Send + Sync {
    fn next_jitter(&self) -> u64;
}

/// Opt-in live retry timing; delegates application event encoding unchanged.
/// The wrapped decisions' retry-delay callback is deliberately replaced.
/// Attempt budgets, cancellation, lease and deadline checks remain authoritative.
///
/// ```
/// use std::time::Duration;
/// use wdrr_scheduler_core::{RetryBackoff, RetryBackoffError};
/// use wdrr_scheduler_runtime::{BackoffDecisions, RetryJitterSource, WorkerDecisions};
///
/// fn configure<'a>(
///     events: &'a dyn WorkerDecisions,
///     jitter: &'a dyn RetryJitterSource,
///     initial: Duration,
///     maximum: Duration,
/// ) -> Result<BackoffDecisions<'a>, RetryBackoffError> {
///     Ok(BackoffDecisions { events, jitter, backoff: RetryBackoff::new(initial, maximum)? })
/// }
/// ```
///
/// Pass the returned adapter as `ClaimWorker::decisions`. Use a fresh
/// application-supplied jitter sample for each requested live retry delay.
pub struct BackoffDecisions<'a> {
    pub events: &'a dyn WorkerDecisions,
    pub backoff: RetryBackoff,
    pub jitter: &'a dyn RetryJitterSource,
}

impl WorkerDecisions for BackoffDecisions<'_> {
    fn success_event(&self, attempt: &StartedAttempt) -> Result<CompletionEvent, ErrorCode> {
        self.events.success_event(attempt)
    }

    fn failure_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        self.events.failure_event(attempt, code)
    }

    fn cancellation_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode> {
        self.events.cancellation_event(attempt, code)
    }

    fn retry_delay(&self, attempt: &StartedAttempt, _: &ErrorCode) -> Result<Duration, ErrorCode> {
        Ok(self
            .backoff
            .delay_after(attempt.attempt_number(), self.jitter.next_jitter()))
    }
}
