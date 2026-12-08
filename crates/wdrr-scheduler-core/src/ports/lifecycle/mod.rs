//! Lifecycle contracts.

mod cancellation;
mod completion;
mod expiry;
mod failure;
mod handler;
mod retry;
mod retry_wake;
mod started_cancellation;

pub use cancellation::{
    CancellationCommand, CancellationError, CancellationEvent, CancellationFuture,
    CancellationOutcome, CancellationRepository,
};
pub use cancellation::{ScopedCancellationCommand, ScopedCancellationRepository};
pub use completion::{
    CompletionEvent, SuccessCompletionError, SuccessCompletionFuture, SuccessCompletionOutcome,
    SuccessCompletionRepository, SuccessEvent,
};
pub use expiry::{
    ExpiredJob, ExpiryBatch, ExpiryError, ExpiryEvent, ExpiryFuture, ExpiryRepository,
    JobExpiryCommand, JobExpiryFuture, JobExpiryOutcome, JobExpiryRepository,
    PartitionExpiryCommand, PartitionExpiryRepository,
};
pub use expiry::{ScopedJobExpiryCommand, ScopedJobExpiryRepository};
pub use failure::{
    FailureCompletionError, FailureCompletionFuture, FailureCompletionOutcome,
    FailureCompletionRepository, FailureEvent,
};
pub use handler::{HandlerFuture, HandlerOutcome, JobHandler};
pub use retry::{RetryError, RetryFuture, RetryOutcome, RetryRepository};
pub use retry_wake::{
    RetryWakeCommand, RetryWakeError, RetryWakeFuture, RetryWakeOutcome, RetryWakeRepository,
    ScopedRetryWakeCommand, ScopedRetryWakeRepository,
};
pub use started_cancellation::{
    StartedCancellationError, StartedCancellationFuture, StartedCancellationOutcome,
    StartedCancellationRepository,
};
