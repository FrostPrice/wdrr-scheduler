//! Bounded audit export through an application-owned durable sink.
use std::{fmt, time::Duration};
use tokio::{sync::watch, time};
use wdrr_scheduler_core::{
    AuditAcknowledgement, AuditBackfillLimit, AuditBackfillReport, AuditExportError,
    AuditExportIdentity, AuditExportLease, AuditExportRepository, AuditId, AuditRecordLimit,
    AuditSink, AuditSinkError,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditReportingError {
    InvalidOperationTimeout,
    InvalidPollDelay,
    Source(AuditExportError),
    Sink(AuditSinkError),
    TimedOut,
}
impl fmt::Display for AuditReportingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOperationTimeout => {
                f.write_str("audit operation timeout must be positive and shorter than its lease")
            }
            Self::InvalidPollDelay => f.write_str("audit reporting poll delays must be positive"),
            Self::Source(error) => fmt::Display::fmt(error, f),
            Self::Sink(error) => fmt::Display::fmt(error, f),
            Self::TimedOut => f.write_str("audit reporting operation timed out"),
        }
    }
}
impl std::error::Error for AuditReportingError {}

/// Explicit application limits; no deployment defaults or sink client are installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditReportingSettings {
    backfill_limit: AuditBackfillLimit,
    record_limit: AuditRecordLimit,
    lease: AuditExportLease,
    operation_timeout: Duration,
    busy_delay: Duration,
    idle_delay: Duration,
    retry_delay: Duration,
}
impl AuditReportingSettings {
    pub fn new(
        backfill_limit: AuditBackfillLimit,
        record_limit: AuditRecordLimit,
        lease: AuditExportLease,
        operation_timeout: Duration,
        busy_delay: Duration,
        idle_delay: Duration,
        retry_delay: Duration,
    ) -> Result<Self, AuditReportingError> {
        if operation_timeout.is_zero() || operation_timeout >= lease.duration() {
            return Err(AuditReportingError::InvalidOperationTimeout);
        }
        if busy_delay.is_zero() || idle_delay.is_zero() || retry_delay.is_zero() {
            return Err(AuditReportingError::InvalidPollDelay);
        }
        Ok(Self {
            backfill_limit,
            record_limit,
            lease,
            operation_timeout,
            busy_delay,
            idle_delay,
            retry_delay,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditDeliveryOutcome {
    /// No current claim. This does not prove all source history is delivered.
    Idle,
    Delivered {
        audit_id: AuditId,
    },
    /// Sink accepted, but the source receipt was expired or superseded.
    LeaseLost {
        audit_id: AuditId,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditReportingStep {
    pub backfill: AuditBackfillReport,
    pub delivery: AuditDeliveryOutcome,
}

/// One sequential lane. Independent lanes may share the durable source/sink.
pub struct AuditReporter<R> {
    repository: R,
    identity: AuditExportIdentity,
    settings: AuditReportingSettings,
}
impl<R: AuditExportRepository> AuditReporter<R> {
    pub fn new(
        repository: R,
        identity: AuditExportIdentity,
        settings: AuditReportingSettings,
    ) -> Self {
        Self {
            repository,
            identity,
            settings,
        }
    }

    /// One bounded backfill commit and one claim/store/ack opportunity. Earlier
    /// source/sink commits survive a later error or timeout and may be replayed.
    /// Sink acceptance must be durable and idempotent under (source, audit ID).
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.audit_reporting.step", skip_all)
    )]
    pub async fn step<S: AuditSink + ?Sized>(
        &self,
        sink: &S,
    ) -> Result<AuditReportingStep, AuditReportingError> {
        time::timeout(self.settings.operation_timeout, self.step_inner(sink))
            .await
            .map_err(|_| AuditReportingError::TimedOut)?
    }

    async fn step_inner<S: AuditSink + ?Sized>(
        &self,
        sink: &S,
    ) -> Result<AuditReportingStep, AuditReportingError> {
        let backfill = self
            .repository
            .backfill(&self.identity, self.settings.backfill_limit)
            .await
            .map_err(AuditReportingError::Source)?;
        let Some(delivery) = self
            .repository
            .claim(
                &self.identity,
                self.settings.lease,
                self.settings.record_limit,
            )
            .await
            .map_err(AuditReportingError::Source)?
        else {
            return Ok(AuditReportingStep {
                backfill,
                delivery: AuditDeliveryOutcome::Idle,
            });
        };
        if delivery.receipt.audit_id != delivery.record.id() {
            return Err(AuditReportingError::Source(
                AuditExportError::InconsistentState,
            ));
        }
        if delivery.record.body().len() > self.settings.record_limit.get() {
            return Err(AuditReportingError::Source(
                AuditExportError::RecordTooLarge {
                    audit_id: delivery.record.id(),
                },
            ));
        }
        sink.store(&self.identity, &delivery.record)
            .await
            .map_err(AuditReportingError::Sink)?;
        let acknowledged = self
            .repository
            .acknowledge(&self.identity, &delivery.receipt)
            .await
            .map_err(AuditReportingError::Source)?;
        let audit_id = delivery.record.id();
        let delivery = match acknowledged {
            AuditAcknowledgement::Acknowledged | AuditAcknowledgement::AlreadyAcknowledged => {
                AuditDeliveryOutcome::Delivered { audit_id }
            }
            AuditAcknowledgement::Stale => AuditDeliveryOutcome::LeaseLost { audit_id },
        };
        Ok(AuditReportingStep { backfill, delivery })
    }

    /// Stop new steps on requested/closed shutdown; finish or time out the current
    /// step. Unavailable operations retry later; conflicts/corruption/size or
    /// version refusals return for application intervention. No sink runs inside
    /// a source transaction retry and no error is converted to successful export.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "wdrr.audit_reporting.run", skip_all)
    )]
    pub async fn run<S: AuditSink + ?Sized>(
        &self,
        sink: &S,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<(), AuditReportingError> {
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let delay = match self.step(sink).await {
                Ok(AuditReportingStep {
                    backfill,
                    delivery: AuditDeliveryOutcome::Idle,
                }) if backfill.complete => self.settings.idle_delay,
                Ok(AuditReportingStep {
                    delivery: AuditDeliveryOutcome::LeaseLost { .. },
                    ..
                }) => self.settings.retry_delay,
                Ok(_) => self.settings.busy_delay,
                Err(
                    AuditReportingError::TimedOut
                    | AuditReportingError::Source(AuditExportError::Unavailable)
                    | AuditReportingError::Sink(AuditSinkError::Unavailable),
                ) => self.settings.retry_delay,
                Err(error) => return Err(error),
            };
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let pause = time::sleep(delay);
            tokio::pin!(pause);
            loop {
                tokio::select! {
                    _=&mut pause => break,
                    changed=stop.changed()=> {if changed.is_err() || *stop.borrow() {return Ok(());}}
                }
            }
        }
    }
}
