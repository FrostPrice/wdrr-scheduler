//! One claimed job's fenced handoff, external attempt, and durable outcome.

use std::time::Duration;

use tokio::time;
use wdrr_scheduler_core::{
    AttemptStartBlock, AttemptStartError, AttemptStartOutcome, AttemptStartRepository, ClaimedJob,
    CompletionEvent, DeclineError, DeclineOutcome, DeclineRepository, ErrorCode, ExecutionTiming,
    FailureCompletionError, FailureCompletionOutcome, FailureCompletionRepository, HandlerOutcome,
    JobHandler, OutboxLimits, RetryError, RetryOutcome, RetryPolicy, RetryRepository,
    StartedAttempt, StartedCancellationError, StartedCancellationOutcome,
    StartedCancellationRepository, SuccessCompletionError, SuccessCompletionOutcome,
    SuccessCompletionRepository,
};

/// Application-owned event encoding and delay selection. Event bodies must be
/// safe for the durable outbox. Retry classification comes from `JobHandler`.
pub trait WorkerDecisions: Send + Sync {
    fn success_event(&self, attempt: &StartedAttempt) -> Result<CompletionEvent, ErrorCode>;
    fn failure_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode>;
    /// Encode a requested cancellation after the handler has returned a
    /// failure or retryable outcome. The body must describe external uncertainty.
    fn cancellation_event(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<CompletionEvent, ErrorCode>;
    fn retry_delay(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<Duration, ErrorCode>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimExecutionOutcome {
    StaleLease,
    /// A previous attempt-start call may have committed. Recovery owns it.
    StartAmbiguous,
    Declined {
        block: AttemptStartBlock,
        truncated_credit: u64,
    },
    /// Preserve the lease for cancellation recovery; declining would strand
    /// the request on an unleased, nonclaimable head.
    CancellationPending,
    /// The provider call may have happened. The lease reaper owns recovery.
    HandlerTimedOut,
    Succeeded(SuccessCompletionOutcome),
    Failed(FailureCompletionOutcome),
    Retried(RetryOutcome),
    Cancelled(StartedCancellationOutcome),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimExecutionError {
    Start(AttemptStartError),
    Decline(DeclineError),
    Decision(ErrorCode),
    Success(SuccessCompletionError),
    Failure(FailureCompletionError),
    Retry(RetryError),
    Cancellation(StartedCancellationError),
}

impl ClaimExecutionError {
    pub(crate) fn unavailable(&self) -> bool {
        matches!(
            self,
            Self::Start(AttemptStartError::Unavailable)
                | Self::Decline(DeclineError::Unavailable)
                | Self::Success(SuccessCompletionError::Unavailable)
                | Self::Failure(FailureCompletionError::Unavailable)
                | Self::Retry(RetryError::Unavailable)
                | Self::Cancellation(StartedCancellationError::Unavailable)
        )
    }
}

impl std::fmt::Display for ClaimExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ClaimExecutionError {}

/// Executes one already claimed job. Claim polling and coordinator ownership
/// are separate. A missing handler result leaves started work for lease-safe
/// recovery. Storage errors can have an uncertain commit, so callers must resolve
/// durable state instead of assuming the job is still leased.
pub struct ClaimWorker<'a> {
    pub start: &'a dyn AttemptStartRepository,
    pub decline: &'a dyn DeclineRepository,
    pub success: &'a dyn SuccessCompletionRepository,
    pub failure: &'a dyn FailureCompletionRepository,
    pub retry: &'a dyn RetryRepository,
    pub cancellation: &'a dyn StartedCancellationRepository,
    pub handler: &'a dyn JobHandler,
    pub decisions: &'a dyn WorkerDecisions,
    pub timing: ExecutionTiming,
    pub retry_policy: RetryPolicy,
    pub outbox_limits: OutboxLimits,
}

impl ClaimWorker<'_> {
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "wdrr_scheduler_runtime::worker",
            name = "wdrr.worker.execute",
            skip_all
        )
    )]
    pub async fn execute(
        &self,
        claim: &ClaimedJob,
    ) -> Result<ClaimExecutionOutcome, ClaimExecutionError> {
        let attempt = match self
            .start
            .start(claim)
            .await
            .map_err(ClaimExecutionError::Start)?
        {
            AttemptStartOutcome::Started(attempt) => attempt,
            AttemptStartOutcome::AlreadyStarted => {
                return Ok(ClaimExecutionOutcome::StartAmbiguous);
            }
            AttemptStartOutcome::StaleLease => return Ok(ClaimExecutionOutcome::StaleLease),
            AttemptStartOutcome::Blocked(AttemptStartBlock::Cancellation) => {
                return Ok(ClaimExecutionOutcome::CancellationPending);
            }
            AttemptStartOutcome::Blocked(block) => {
                let outcome = self
                    .decline
                    .decline(claim)
                    .await
                    .map_err(ClaimExecutionError::Decline)?;
                return Ok(match outcome {
                    DeclineOutcome::Declined { truncated_credit } => {
                        ClaimExecutionOutcome::Declined {
                            block,
                            truncated_credit,
                        }
                    }
                    DeclineOutcome::StaleLease => ClaimExecutionOutcome::StaleLease,
                    DeclineOutcome::AlreadyStarted => ClaimExecutionOutcome::StartAmbiguous,
                    DeclineOutcome::CancellationRequested => {
                        ClaimExecutionOutcome::CancellationPending
                    }
                });
            }
        };

        // The application owns provider-client timeouts and their classification.
        // This outer budget covers the whole handler future; exhaustion yields
        // no reported outcome and leaves the started lease for safe recovery.
        let handler_result = time::timeout(
            self.timing.handler_timeout(),
            self.handler.execute(&attempt),
        );
        #[cfg(feature = "tracing")]
        let handler_result = tracing::Instrument::instrument(
            handler_result,
            tracing::info_span!(target: "wdrr_scheduler_runtime::worker", "wdrr.worker.handler"),
        );
        let handler_result = handler_result.await;
        let Ok(handler_result) = handler_result else {
            return Ok(ClaimExecutionOutcome::HandlerTimedOut);
        };

        match handler_result {
            HandlerOutcome::Succeeded => {
                let event = self
                    .decisions
                    .success_event(&attempt)
                    .map_err(ClaimExecutionError::Decision)?;
                let outcome = self
                    .success
                    .complete_success(&attempt, &event, self.outbox_limits)
                    .await
                    .map_err(ClaimExecutionError::Success)?;
                Ok(ClaimExecutionOutcome::Succeeded(outcome))
            }
            HandlerOutcome::TerminalFailure { code } => self.fail(&attempt, &code).await,
            HandlerOutcome::Retryable { code } => {
                if !self
                    .retry_policy
                    .may_retry_after(attempt.attempt_number().get())
                {
                    return self.fail(&attempt, &code).await;
                }
                let delay = self
                    .decisions
                    .retry_delay(&attempt, &code)
                    .map_err(ClaimExecutionError::Decision)?;
                let outcome = self
                    .retry
                    .schedule_retry(&attempt, self.retry_policy, delay)
                    .await
                    .map_err(ClaimExecutionError::Retry)?;
                if outcome == RetryOutcome::CancellationRequested {
                    self.acknowledge_cancellation(&attempt, &code).await
                } else if outcome == RetryOutcome::AttemptsExhausted {
                    self.fail(&attempt, &code).await
                } else {
                    Ok(ClaimExecutionOutcome::Retried(outcome))
                }
            }
        }
    }

    async fn fail(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<ClaimExecutionOutcome, ClaimExecutionError> {
        let event = self
            .decisions
            .failure_event(attempt, code)
            .map_err(ClaimExecutionError::Decision)?;
        let outcome = self
            .failure
            .complete_failure(attempt, &event, self.outbox_limits)
            .await
            .map_err(ClaimExecutionError::Failure)?;
        if outcome == FailureCompletionOutcome::CancellationRequested {
            self.acknowledge_cancellation(attempt, code).await
        } else {
            Ok(ClaimExecutionOutcome::Failed(outcome))
        }
    }

    async fn acknowledge_cancellation(
        &self,
        attempt: &StartedAttempt,
        code: &ErrorCode,
    ) -> Result<ClaimExecutionOutcome, ClaimExecutionError> {
        let event = self
            .decisions
            .cancellation_event(attempt, code)
            .map_err(ClaimExecutionError::Decision)?;
        let outcome = self
            .cancellation
            .acknowledge(attempt, &event, self.outbox_limits)
            .await
            .map_err(ClaimExecutionError::Cancellation)?;
        Ok(ClaimExecutionOutcome::Cancelled(outcome))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unavailable_writes_allow_continued_polling() {
        use ClaimExecutionError::*;
        for error in [
            Start(AttemptStartError::Unavailable),
            Decline(DeclineError::Unavailable),
            Success(SuccessCompletionError::Unavailable),
            Failure(FailureCompletionError::Unavailable),
            Retry(RetryError::Unavailable),
            Cancellation(StartedCancellationError::Unavailable),
        ] {
            assert!(error.unavailable());
        }
        for error in [
            Start(AttemptStartError::RateSlotOutOfRange),
            Decline(DeclineError::InconsistentState),
            Success(SuccessCompletionError::BodyTooLarge),
            Failure(FailureCompletionError::VersionExhausted),
            Retry(RetryError::InvalidDelay),
            Cancellation(StartedCancellationError::InconsistentState),
            Decision(ErrorCode::new("unavailable").unwrap()),
        ] {
            assert!(!error.unavailable());
        }
    }
}
