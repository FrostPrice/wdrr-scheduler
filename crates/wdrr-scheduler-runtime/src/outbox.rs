//! Continuous, stoppable polling around the one-event PostgreSQL dispatcher.

use std::time::Duration;

use tokio::{sync::watch, time};
use wdrr_scheduler_core::OutboxPublisher;
use wdrr_scheduler_postgres::{
    OutboxDispatchError, OutboxDispatchOutcome, PostgresOutboxDispatcher,
};

const MAX_LEASE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboxRunError {
    InvalidLease,
    InvalidDispatchTimeout,
    InvalidPollDelay,
    Dispatch(OutboxDispatchError),
}

impl std::fmt::Display for OutboxRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for OutboxRunError {}

/// One sequential publisher lane. Start several runners for parallelism.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxRunSettings {
    lease: Duration,
    dispatch_timeout: Duration,
    idle_delay: Duration,
    retry_delay: Duration,
}

impl OutboxRunSettings {
    pub fn new(
        lease: Duration,
        dispatch_timeout: Duration,
        idle_delay: Duration,
        retry_delay: Duration,
    ) -> Result<Self, OutboxRunError> {
        if lease.is_zero() || lease > MAX_LEASE || !lease.subsec_nanos().is_multiple_of(1_000) {
            return Err(OutboxRunError::InvalidLease);
        }
        if dispatch_timeout.is_zero() || dispatch_timeout >= lease {
            return Err(OutboxRunError::InvalidDispatchTimeout);
        }
        if idle_delay.is_zero() || retry_delay.is_zero() {
            return Err(OutboxRunError::InvalidPollDelay);
        }
        Ok(Self {
            lease,
            dispatch_timeout,
            idle_delay,
            retry_delay,
        })
    }
}

#[derive(Clone)]
pub struct OutboxRunner {
    dispatcher: PostgresOutboxDispatcher,
    settings: OutboxRunSettings,
}

impl OutboxRunner {
    pub fn new(dispatcher: PostgresOutboxDispatcher, settings: OutboxRunSettings) -> Self {
        Self {
            dispatcher,
            settings,
        }
    }

    /// Stops after the current dispatch returns or times out. A timed-out
    /// delivery may have reached the transport and can be retried with its
    /// unchanged delivery ID after the durable claim lease expires.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.outbox.run", skip_all)
    )]
    pub async fn run<P: OutboxPublisher + ?Sized>(
        &self,
        publisher: &P,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<(), OutboxRunError> {
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let dispatch = time::timeout(
                self.settings.dispatch_timeout,
                self.dispatcher.dispatch_one(publisher, self.settings.lease),
            );
            #[cfg(feature = "tracing")]
            let dispatch = tracing::Instrument::instrument(
                dispatch,
                tracing::info_span!("wdrr.outbox.dispatch"),
            );
            let result = dispatch.await;
            let delay = match result {
                Ok(Ok(OutboxDispatchOutcome::Published { .. })) => continue,
                Ok(Ok(OutboxDispatchOutcome::Idle)) => self.settings.idle_delay,
                Ok(Ok(
                    OutboxDispatchOutcome::PublishFailed { .. }
                    | OutboxDispatchOutcome::LeaseLost { .. },
                ))
                | Ok(Err(OutboxDispatchError::Unavailable))
                | Err(_) => self.settings.retry_delay,
                Ok(Err(error)) => return Err(OutboxRunError::Dispatch(error)),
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
