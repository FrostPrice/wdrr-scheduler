//! Sequential, stoppable partition claim and worker loop.

use std::{num::NonZeroU16, time::Duration};

use tokio::sync::{Mutex, watch};
use wdrr_scheduler_core::{ClaimTiming, CoordinatorLease, LeaseToken, WorkerId};

use crate::{
    ClaimExecutionError, ClaimWorker, DispatchError, DispatchOutcome, PartitionDispatch,
    PartitionWakeHints,
};

/// The caller must return a fresh globally unique token on every call, even
/// after a timed-out dispatch whose claim transaction may have committed.
pub trait LeaseTokenSource: Send + Sync {
    fn next_token(&self) -> LeaseToken;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionRunError {
    InvalidTiming,
    Dispatch(DispatchError),
    Worker(ClaimExecutionError),
}

impl std::fmt::Display for PartitionRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for PartitionRunError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRunSettings {
    dispatch_timeout: Duration,
    idle_delay: Duration,
    retry_delay: Duration,
    max_continuations: NonZeroU16,
}

impl PartitionRunSettings {
    pub fn new(
        dispatch_timeout: Duration,
        idle_delay: Duration,
        retry_delay: Duration,
        max_continuations: NonZeroU16,
    ) -> Result<Self, PartitionRunError> {
        if dispatch_timeout.is_zero() || idle_delay.is_zero() || retry_delay.is_zero() {
            return Err(PartitionRunError::InvalidTiming);
        }
        Ok(Self {
            dispatch_timeout,
            idle_delay,
            retry_delay,
            max_continuations,
        })
    }
}

/// One worker lane. The next claim waits for the previous worker to return.
/// An unavailable worker write delays the next dispatch. The caller must
/// run lease recovery independently to settle any abandoned work.
/// Shutdown declines a claim whose handoff has not started, then waits for an
/// already executing worker; its external call is bounded by
/// `ClaimWorker`'s handler timeout, while database calls need operational
/// connection/query timeouts from their adapter or pool configuration.
pub struct PartitionRunner<'a> {
    pub dispatch: PartitionDispatch<'a>,
    pub worker: ClaimWorker<'a>,
    pub worker_id: &'a WorkerId,
    pub tokens: &'a dyn LeaseTokenSource,
    pub settings: PartitionRunSettings,
}

// The pool can only forward shutdown between lane polls. A single poll
// can finish a claim and enter the worker before the supervisor runs again.
fn stopping(stop: &watch::Receiver<bool>, external: Option<&watch::Receiver<bool>>) -> bool {
    let requested =
        |signal: &watch::Receiver<bool>| *signal.borrow() || signal.has_changed().is_err();
    requested(stop) || external.is_some_and(requested)
}

impl PartitionRunner<'_> {
    pub async fn run(&self, stop: &mut watch::Receiver<bool>) -> Result<(), PartitionRunError> {
        self.run_with_options(stop, None, None, None).await
    }

    /// Optional hints only shorten eligible idle waits; periodic polling remains.
    pub async fn run_with_wake_hints(
        &self,
        stop: &mut watch::Receiver<bool>,
        hints: &PartitionWakeHints<'_>,
    ) -> Result<(), PartitionRunError> {
        self.run_with_options(stop, None, None, Some(hints)).await
    }

    pub(crate) fn validate_options(
        &self,
        hints: Option<&PartitionWakeHints<'_>>,
    ) -> Result<(), PartitionRunError> {
        if self.settings.dispatch_timeout >= self.dispatch.coordinator_lease
            || CoordinatorLease::duration_micros(self.dispatch.coordinator_lease).is_err()
            || self.worker.timing.handler_timeout() != self.dispatch.timing.handler_timeout()
        {
            return Err(PartitionRunError::InvalidTiming);
        }
        ClaimTiming::new(self.dispatch.timing, self.dispatch.handoff)
            .map_err(|_| PartitionRunError::InvalidTiming)?;
        if let Some(hints) = hints {
            hints.validate(self.settings.idle_delay)?;
        }
        Ok(())
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "wdrr_scheduler_runtime::partition_runner",
            name = "wdrr.partition.run",
            skip_all
        )
    )]
    pub(crate) async fn run_with_options(
        &self,
        stop: &mut watch::Receiver<bool>,
        external_stop: Option<&watch::Receiver<bool>>,
        dispatch_lock: Option<&Mutex<()>>,
        hints: Option<&PartitionWakeHints<'_>>,
    ) -> Result<(), PartitionRunError> {
        self.validate_options(hints)?;
        let mut continuations = 0_u16;
        loop {
            if stopping(stop, external_stop) {
                return Ok(());
            }
            let Some(result) = crate::polling::timeout(self.settings.dispatch_timeout, async {
                let _guard = match dispatch_lock {
                    Some(lock) => Some(lock.lock().await),
                    None => None,
                };
                // Shutdown or a sibling failure can arrive while this lane
                // waits for the previous dispatch to release the partition.
                if stopping(stop, external_stop) {
                    return None;
                }
                let token = self.tokens.next_token();
                Some(self.dispatch.dispatch_once(self.worker_id, &token).await)
            })
            .await
            .transpose() else {
                return Ok(());
            };
            let mut hint_eligible = matches!(
                &result,
                Ok(Ok(
                    DispatchOutcome::NoActiveQueue | DispatchOutcome::RateUnavailable
                ))
            );
            let delay = match result {
                Ok(Ok(DispatchOutcome::Claimed(claim))) => {
                    continuations = 0;
                    if stopping(stop, external_stop) {
                        // A claim can commit while shutdown is requested.
                        // Release its unstarted reservation before exiting;
                        // cancellation or a stale token retains its normal
                        // fenced recovery path.
                        self.worker.decline.decline(&claim).await.map_err(|error| {
                            PartitionRunError::Worker(ClaimExecutionError::Decline(error))
                        })?;
                        return Ok(());
                    }
                    match self.worker.execute(&claim).await {
                        Ok(_) => continue,
                        Err(error) if error.unavailable() => {
                            // The write may have committed. Only resume dispatch,
                            // with a fresh token, after the ordinary retry delay.
                            #[cfg(feature = "tracing")]
                            tracing::warn!(
                                target: "wdrr_scheduler_runtime::partition_runner",
                                "worker write unavailable, delaying dispatch"
                            );
                            self.settings.retry_delay
                        }
                        Err(error) => return Err(PartitionRunError::Worker(error)),
                    }
                }
                Ok(Ok(DispatchOutcome::Continue)) => {
                    continuations += 1;
                    if continuations < self.settings.max_continuations.get() {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    continuations = 0;
                    // Advice may shorten this already configured yield; the
                    // bounded scan itself never establishes idle.
                    hint_eligible = true;
                    self.settings.idle_delay
                }
                Ok(Ok(DispatchOutcome::NoActiveQueue | DispatchOutcome::RateUnavailable)) => {
                    continuations = 0;
                    self.settings.idle_delay
                }
                Ok(Ok(
                    DispatchOutcome::CoordinatorUnavailable
                    | DispatchOutcome::StaleCoordinator
                    | DispatchOutcome::PartitionUnavailable
                    | DispatchOutcome::CapacityUnavailable,
                ))
                | Ok(Err(DispatchError::Coordinator(
                    wdrr_scheduler_core::CoordinatorError::Unavailable,
                )))
                | Ok(Err(DispatchError::Preparation(
                    wdrr_scheduler_core::RingPreparationError::Unavailable,
                )))
                | Ok(Err(DispatchError::Claim(wdrr_scheduler_core::ClaimError::Unavailable)))
                | Err(_) => {
                    continuations = 0;
                    self.settings.retry_delay
                }
                Ok(Err(error)) => return Err(PartitionRunError::Dispatch(error)),
            };
            // An external stop can arrive in the dispatch poll itself.
            // Avoid starting hint I/O before the pool forwards it.
            if stopping(stop, external_stop) {
                return Ok(());
            }
            if hint_eligible && let Some(hints) = hints {
                if hints.wait(self.dispatch.partition, delay, stop).await? {
                    return Ok(());
                }
                continue;
            }
            if crate::polling::stopped_during(stop, delay).await {
                return Ok(());
            }
        }
    }
}
