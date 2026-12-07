//! Sequential polling of bounded, independently fenced lifecycle reapers.

use std::{num::NonZeroU16, time::Duration};

use tokio::{sync::watch, time};
use wdrr_scheduler_core::{
    CancellationEvent, CompletionEvent, ExhaustedLeaseRecoveryError,
    ExhaustedLeaseRecoveryRepository, ExpiryError, ExpiryRepository, HandoffRecoveryError,
    HandoffRecoveryRepository, InsufficientWindowRecoveryError,
    InsufficientWindowRecoveryRepository, LeasedCancellationError,
    LeasedCancellationRecoveryRepository, LeasedExpiryError, LeasedExpiryRepository, OutboxLimits,
    RecoveryCategory, RecoveryObservation, RecoveryObserver, RetryPolicy,
    StartedLeaseRecoveryError, StartedLeaseRecoveryRepository,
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
        self.recover_once_observed(&NoopObserver).await
    }

    /// Observe returned batch results after repository calls. A later failure or
    /// timeout does not undo earlier commits; counters cannot infer unreturned work.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.recovery.cycle", skip_all)
    )]
    pub async fn recover_once_observed(
        &self,
        observer: &dyn RecoveryObserver,
    ) -> Result<usize, RecoveryRunError> {
        let limit = self.settings.batch_limit;
        let inputs = &self.inputs;
        if inputs.started_retry_delay.as_micros() == 0
            || inputs.started_retry_delay.as_micros() > i64::MAX as u128
        {
            return Err(RecoveryRunError::InvalidTiming);
        }
        let mut changed = report_batch(
            observer,
            RecoveryCategory::Cancellation,
            self.cancellation
                .recover_requested(limit, inputs.cancellation_event, inputs.outbox_limits)
                .await
                .map(|b| b.cancelled.len())
                .map_err(RecoveryRunError::Cancellation),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::LeasedExpiry,
            self.leased_expiry
                .expire_due(limit, inputs.leased_expiry_event, inputs.outbox_limits)
                .await
                .map(|b| b.expired.len())
                .map_err(RecoveryRunError::LeasedExpiry),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::Handoff,
            self.handoff
                .recover_expired(limit)
                .await
                .map(|b| b.recovered.len())
                .map_err(RecoveryRunError::Handoff),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::UnleasedExpiry,
            self.unleased_expiry
                .expire_due(limit, inputs.unleased_expiry_event, inputs.outbox_limits)
                .await
                .map(|b| b.expired.len())
                .map_err(RecoveryRunError::UnleasedExpiry),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::Exhausted,
            self.exhausted
                .fail_exhausted(
                    limit,
                    inputs.retry_policy,
                    inputs.exhausted_event,
                    inputs.outbox_limits,
                )
                .await
                .map(|b| b.failed.len())
                .map_err(RecoveryRunError::Exhausted),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::InsufficientWindow,
            self.insufficient_window
                .fail_insufficient_window(
                    limit,
                    inputs.retry_policy,
                    inputs.started_retry_delay,
                    inputs.insufficient_window_event,
                    inputs.outbox_limits,
                )
                .await
                .map(|b| b.failed.len())
                .map_err(RecoveryRunError::InsufficientWindow),
        )?;
        changed += report_batch(
            observer,
            RecoveryCategory::StartedRetry,
            self.started
                .recover_expired(limit, inputs.retry_policy, inputs.started_retry_delay)
                .await
                .map(|b| b.retried.len())
                .map_err(RecoveryRunError::Started),
        )?;
        Ok(changed)
    }

    /// Stops between cycles. A timed-out cycle may already have committed
    /// some transitions; the next cycle safely rechecks durable state.
    pub async fn run(&self, stop: &mut watch::Receiver<bool>) -> Result<(), RecoveryRunError> {
        self.run_observed(stop, &NoopObserver).await
    }

    /// Continuous recovery with local, non-authoritative telemetry.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.recovery.run", skip_all)
    )]
    pub async fn run_observed(
        &self,
        stop: &mut watch::Receiver<bool>,
        observer: &dyn RecoveryObserver,
    ) -> Result<(), RecoveryRunError> {
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let delay = match time::timeout(
                self.settings.cycle_timeout,
                self.recover_once_observed(observer),
            )
            .await
            {
                Ok(Ok(0)) => self.settings.idle_delay,
                Ok(Ok(_)) => self.settings.busy_delay,
                Ok(Err(error)) if error.unavailable() => self.settings.retry_delay,
                Err(_) => {
                    observer.observe(RecoveryObservation::CycleTimedOut);
                    self.settings.retry_delay
                }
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

struct NoopObserver;
impl RecoveryObserver for NoopObserver {
    fn observe(&self, _: RecoveryObservation) {}
}
fn report_batch(
    observer: &dyn RecoveryObserver,
    category: RecoveryCategory,
    result: Result<usize, RecoveryRunError>,
) -> Result<usize, RecoveryRunError> {
    observer.observe(match &result {
        Ok(transitions) => RecoveryObservation::BatchCompleted {
            category,
            transitions: *transitions,
        },
        Err(_) => RecoveryObservation::BatchFailed { category },
    });
    result
}
