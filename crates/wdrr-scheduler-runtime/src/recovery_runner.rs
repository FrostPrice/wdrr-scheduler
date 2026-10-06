//! Sequential polling of bounded, independently fenced lifecycle reapers.

use std::{num::NonZeroU16, time::Duration};

use tokio::{sync::watch, time};
use wdrr_scheduler_core::{
    CancellationEvent, CompletionEvent, ExhaustedLeaseRecoveryError,
    ExhaustedLeaseRecoveryRepository, ExpiryError, ExpiryRepository, HandoffRecoveryError,
    HandoffRecoveryRepository, InsufficientWindowRecoveryError,
    InsufficientWindowRecoveryRepository, LeasedCancellationError,
    LeasedCancellationRecoveryRepository, LeasedExpiryError, LeasedExpiryRepository, OutboxLimits,
    RetryPolicy, StartedLeaseRecoveryError, StartedLeaseRecoveryRepository,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryRunError {
    InvalidTiming,
    Cancellation(LeasedCancellationError),
    LeasedExpiry(LeasedExpiryError),
    Handoff(HandoffRecoveryError),
    UnleasedExpiry(ExpiryError),
    Exhausted(ExhaustedLeaseRecoveryError),
    InsufficientWindow(InsufficientWindowRecoveryError),
    Started(StartedLeaseRecoveryError),
}

impl RecoveryRunError {
    fn unavailable(self) -> bool {
        matches!(
            self,
            Self::Cancellation(LeasedCancellationError::Unavailable)
                | Self::LeasedExpiry(LeasedExpiryError::Unavailable)
                | Self::Handoff(HandoffRecoveryError::Unavailable)
                | Self::UnleasedExpiry(ExpiryError::Unavailable)
                | Self::Exhausted(ExhaustedLeaseRecoveryError::Unavailable)
                | Self::InsufficientWindow(InsufficientWindowRecoveryError::Unavailable)
                | Self::Started(StartedLeaseRecoveryError::Unavailable)
        )
    }
}

impl std::fmt::Display for RecoveryRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for RecoveryRunError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryRunSettings {
    batch_limit: NonZeroU16,
    cycle_timeout: Duration,
    busy_delay: Duration,
    idle_delay: Duration,
    retry_delay: Duration,
}

impl RecoveryRunSettings {
    pub fn new(
        batch_limit: NonZeroU16,
        cycle_timeout: Duration,
        busy_delay: Duration,
        idle_delay: Duration,
        retry_delay: Duration,
    ) -> Result<Self, RecoveryRunError> {
        if cycle_timeout.is_zero()
            || busy_delay.is_zero()
            || idle_delay.is_zero()
            || retry_delay.is_zero()
        {
            return Err(RecoveryRunError::InvalidTiming);
        }
        Ok(Self {
            batch_limit,
            cycle_timeout,
            busy_delay,
            idle_delay,
            retry_delay,
        })
    }
}

/// Caller-owned event bodies and retry policy. Each terminal transaction
/// validates its body size and records its delivery atomically.
pub struct RecoveryInputs<'a> {
    pub cancellation_event: &'a CancellationEvent,
    pub leased_expiry_event: &'a CompletionEvent,
    pub unleased_expiry_event: &'a CompletionEvent,
    pub exhausted_event: &'a CompletionEvent,
    pub insufficient_window_event: &'a CompletionEvent,
    pub outbox_limits: OutboxLimits,
    pub retry_policy: RetryPolicy,
    pub started_retry_delay: Duration,
}

/// Runs one bounded batch per recovery category per cycle. Each adapter
/// rechecks eligibility and lease authority in PostgreSQL; replicas may run
/// this loop concurrently. The order prioritizes cancellation and deadlines.
pub struct RecoveryRunner<'a> {
    pub cancellation: &'a dyn LeasedCancellationRecoveryRepository,
    pub leased_expiry: &'a dyn LeasedExpiryRepository,
    pub handoff: &'a dyn HandoffRecoveryRepository,
    pub unleased_expiry: &'a dyn ExpiryRepository,
    pub exhausted: &'a dyn ExhaustedLeaseRecoveryRepository,
    pub insufficient_window: &'a dyn InsufficientWindowRecoveryRepository,
    pub started: &'a dyn StartedLeaseRecoveryRepository,
    pub inputs: RecoveryInputs<'a>,
    pub settings: RecoveryRunSettings,
}

impl RecoveryRunner<'_> {
    /// Returns the number of durable transitions in one bounded cycle.
    pub async fn recover_once(&self) -> Result<usize, RecoveryRunError> {
        let limit = self.settings.batch_limit;
        let inputs = &self.inputs;
        if inputs.started_retry_delay.as_micros() == 0
            || inputs.started_retry_delay.as_micros() > i64::MAX as u128
        {
            return Err(RecoveryRunError::InvalidTiming);
        }
        let mut changed = self
            .cancellation
            .recover_requested(limit, inputs.cancellation_event, inputs.outbox_limits)
            .await
            .map_err(RecoveryRunError::Cancellation)?
            .cancelled
            .len();
        changed += self
            .leased_expiry
            .expire_due(limit, inputs.leased_expiry_event, inputs.outbox_limits)
            .await
            .map_err(RecoveryRunError::LeasedExpiry)?
            .expired
            .len();
        changed += self
            .handoff
            .recover_expired(limit)
            .await
            .map_err(RecoveryRunError::Handoff)?
            .recovered
            .len();
        changed += self
            .unleased_expiry
            .expire_due(limit, inputs.unleased_expiry_event, inputs.outbox_limits)
            .await
            .map_err(RecoveryRunError::UnleasedExpiry)?
            .expired
            .len();
        changed += self
            .exhausted
            .fail_exhausted(
                limit,
                inputs.retry_policy,
                inputs.exhausted_event,
                inputs.outbox_limits,
            )
            .await
            .map_err(RecoveryRunError::Exhausted)?
            .failed
            .len();
        changed += self
            .insufficient_window
            .fail_insufficient_window(
                limit,
                inputs.retry_policy,
                inputs.started_retry_delay,
                inputs.insufficient_window_event,
                inputs.outbox_limits,
            )
            .await
            .map_err(RecoveryRunError::InsufficientWindow)?
            .failed
            .len();
        changed += self
            .started
            .recover_expired(limit, inputs.retry_policy, inputs.started_retry_delay)
            .await
            .map_err(RecoveryRunError::Started)?
            .retried
            .len();
        Ok(changed)
    }

    /// Stops between cycles. A timed-out cycle may already have committed
    /// some transitions; the next cycle safely rechecks durable state.
    pub async fn run(&self, stop: &mut watch::Receiver<bool>) -> Result<(), RecoveryRunError> {
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let delay = match time::timeout(self.settings.cycle_timeout, self.recover_once()).await
            {
                Ok(Ok(0)) => self.settings.idle_delay,
                Ok(Ok(_)) => self.settings.busy_delay,
                Ok(Err(error)) if error.unavailable() => self.settings.retry_delay,
                Err(_) => self.settings.retry_delay,
                Ok(Err(error)) => return Err(error),
            };
            tokio::select! {
                _ = time::sleep(delay) => {},
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() { return Ok(()); }
                }
            }
        }
    }
}
