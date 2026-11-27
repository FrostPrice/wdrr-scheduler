use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::num::NonZeroU16;
use std::pin::Pin;

use crate::{CompletionEvent, DeliveryId, JobId, OutboxLimits, TransitionVersion};

/// Application-encoded event used for each expiry in one bounded batch.
/// The envelope supplies the individual job ID and transition version.
pub type ExpiryEvent = CompletionEvent;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiredJob {
    pub job_id: JobId,
    pub delivery_id: DeliveryId,
    pub transition_version: TransitionVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpiryBatch {
    pub expired: Vec<ExpiredJob>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryError {
    BodyTooLarge,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}

impl Display for ExpiryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BodyTooLarge => f.write_str("outbox event body exceeds configured limit"),
            Self::VersionExhausted => f.write_str("job transition version is exhausted"),
            Self::InconsistentState => f.write_str("inconsistent durable expiry state"),
            Self::Unavailable => f.write_str("expiry unavailable"),
        }
    }
}

impl Error for ExpiryError {}

pub type ExpiryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ExpiryBatch, ExpiryError>> + Send + 'a>>;

/// Expires up to a bounded number of due, unleased jobs using database time.
/// Each terminal transition commits FIFO state, counters, audit, and outbox
/// together. A leased job is never inferred safe to expire through this port.
pub trait ExpiryRepository: Send + Sync {
    fn expire_due<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> ExpiryFuture<'a>;
}

/// Application-authorized expiry of one job after its persisted deadline.
pub struct JobExpiryCommand {
    pub job_id: JobId,
    pub actor: crate::ActorId,
    pub reason: crate::ErrorCode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobExpiryOutcome {
    Expired(ExpiredJob),
    AlreadyExpired(ExpiredJob),
    NotDue,
    /// Leased work requires the separate lease-safe recovery path.
    Leased,
    AlreadyTerminal,
    NotFound,
}

pub type JobExpiryFuture<'a> =
    Pin<Box<dyn Future<Output = Result<JobExpiryOutcome, ExpiryError>> + Send + 'a>>;

/// Uses database time and commits FIFO, counters, audit, and outbox together.
/// The application authorizes the actor before calling this port.
pub trait JobExpiryRepository: Send + Sync {
    fn expire_job<'a>(
        &'a self,
        command: &'a JobExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> JobExpiryFuture<'a>;
}

/// A bounded expiry pass restricted to one fairness partition.
/// Each job commits independently; an error can follow committed expiries.
pub struct PartitionExpiryCommand {
    pub partition: crate::PartitionKey,
    pub actor: crate::ActorId,
    pub reason: crate::ErrorCode,
    pub limit: NonZeroU16,
}

/// Application-authorized, partition-scoped cleanup of due unleased work.
/// A bounded pass may skip candidates changed by another writer. Repeat passes
/// to drain the backlog; an empty result is not a claim about leased work.
pub trait PartitionExpiryRepository: Send + Sync {
    fn expire_partition<'a>(
        &'a self,
        command: &'a PartitionExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> ExpiryFuture<'a>;
}

/// Exact application-authorized identity for a current-job lifecycle command.
pub struct ScopedJobExpiryCommand {
    pub scope: crate::JobInspectionScope,
    pub actor: crate::ActorId,
    pub reason: crate::ErrorCode,
}

/// Same lifecycle rules as JobExpiryRepository, with all identity predicates
/// at discovery and under normal writer locks. Scope mismatch returns NotFound.
pub trait ScopedJobExpiryRepository: Send + Sync {
    fn expire_job_scoped<'a>(
        &'a self,
        command: &'a ScopedJobExpiryCommand,
        event: &'a ExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> JobExpiryFuture<'a>;
}
