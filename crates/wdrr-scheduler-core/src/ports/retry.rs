use std::{error::Error, fmt, future::Future, pin::Pin, time::Duration};

use crate::{RetryPolicy, StartedAttempt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryOutcome {
    Scheduled,
    StaleLease,
    NotStarted,
    AttemptsExhausted,
    CancellationRequested,
    BusinessDeadlineElapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryError {
    InvalidDelay,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl fmt::Display for RetryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Error for RetryError {}

pub type RetryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RetryOutcome, RetryError>> + Send + 'a>>;

/// Releases a live started lease after a retryable worker outcome.
/// The caller supplies a positive policy delay; this boundary does not classify failures.
pub trait RetryRepository: Send + Sync {
    fn schedule_retry<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        policy: RetryPolicy,
        delay: Duration,
    ) -> RetryFuture<'a>;
}
