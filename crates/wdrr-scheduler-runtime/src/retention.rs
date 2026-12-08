//! Opt-in global content maintenance with independent bounded sweeps.
use std::time::Duration;
use tokio::{sync::watch, time};
use wdrr_scheduler_core::{
    ActorId, ErrorCode, RetentionClass, RetentionCommand, RetentionError, RetentionLimit,
    RetentionRepository, RetentionWindow,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionRunError {
    NoEnabledClass,
    InvalidTiming,
    Pass(RetentionError),
}
impl std::fmt::Display for RetentionRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for RetentionRunError {}

/// None retains that class indefinitely. All numeric policy is application
/// supplied. Every pass, including a full page, is followed by a positive delay.
#[derive(Debug, Clone, Copy)]
pub struct RetentionRunSettings {
    windows: [Option<RetentionWindow>; 2],
    limit: RetentionLimit,
    pass_timeout: Duration,
    pass_delay: Duration,
    retry_delay: Duration,
}
impl RetentionRunSettings {
    pub fn new(
        terminal_payloads: Option<RetentionWindow>,
        published_bodies: Option<RetentionWindow>,
        limit: RetentionLimit,
        pass_timeout: Duration,
        pass_delay: Duration,
        retry_delay: Duration,
    ) -> Result<Self, RetentionRunError> {
        if terminal_payloads.is_none() && published_bodies.is_none() {
            return Err(RetentionRunError::NoEnabledClass);
        }
        if [pass_timeout, pass_delay, retry_delay]
            .into_iter()
            .any(|value| value.is_zero() || value > Duration::from_secs(86_400))
        {
            return Err(RetentionRunError::InvalidTiming);
        }
        Ok(Self {
            windows: [terminal_payloads, published_bodies],
            limit,
            pass_timeout,
            pass_delay,
            retry_delay,
        })
    }
}

pub struct RetentionRunner<R> {
    repository: R,
    settings: RetentionRunSettings,
    actor: ActorId,
    reason: ErrorCode,
}
impl<R: RetentionRepository> RetentionRunner<R> {
    pub fn new(
        repository: R,
        settings: RetentionRunSettings,
        actor: ActorId,
        reason: ErrorCode,
    ) -> Self {
        Self {
            repository,
            settings,
            actor,
            reason,
        }
    }

    /// Stops between passes or during delays. In-flight passes finish or time
    /// out; uncertain commits are replayable. Restart begins fresh sweeps. This
    /// loop does not establish durable totals, archival, or physical erasure.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.retention.run", skip_all)
    )]
    pub async fn run(&self, stop: &mut watch::Receiver<bool>) -> Result<(), RetentionRunError> {
        let mut cursors = [None, None];
        let mut index = 0;
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let current = index;
            index = 1 - index;
            let Some(window) = self.settings.windows[current] else {
                continue;
            };
            let command = RetentionCommand {
                class: if current == 0 {
                    RetentionClass::TerminalJobPayload
                } else {
                    RetentionClass::PublishedOutboxBody
                },
                window,
                limit: self.settings.limit,
                after: cursors[current].clone(),
                actor: self.actor.clone(),
                reason: self.reason.clone(),
            };
            let pass = time::timeout(self.settings.pass_timeout, self.repository.scrub(&command));
            #[cfg(feature = "tracing")]
            let pass =
                tracing::Instrument::instrument(pass, tracing::info_span!("wdrr.retention.pass"));
            let delay = match pass.await {
                Ok(Ok(batch)) => {
                    cursors[current] = batch.next;
                    self.settings.pass_delay
                }
                Ok(Err(RetentionError::Unavailable)) | Err(_) => self.settings.retry_delay,
                Ok(Err(error)) => return Err(RetentionRunError::Pass(error)),
            };
            let sleep = time::sleep(delay);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    _ = &mut sleep => break,
                    changed = stop.changed() => {
                        if changed.is_err() || *stop.borrow() { return Ok(()); }
                    }
                }
            }
        }
    }
}
