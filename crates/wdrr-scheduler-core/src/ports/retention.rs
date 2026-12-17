use std::{
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    time::{Duration, SystemTime},
};

use crate::{ActorId, ErrorCode, RetentionRecordId};

/// Database-wide content class. Identity, lifecycle, delivery and audit metadata
/// are retained indefinitely. This port does not delete rows or external objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionClass {
    TerminalJobPayload,
    PublishedOutboxBody,
}

/// Explicit positive window, at whole-microsecond precision, up to 36,500 days.
/// Applications choose the window; no business retention default is supplied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionWindow(Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionConfigError {
    InvalidWindow,
    InvalidLimit,
}
impl fmt::Display for RetentionConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl Error for RetentionConfigError {}

impl RetentionWindow {
    pub fn new(value: Duration) -> Result<Self, RetentionConfigError> {
        if value.is_zero()
            || value > Duration::from_secs(36_500 * 86_400)
            || !value.subsec_nanos().is_multiple_of(1_000)
        {
            return Err(RetentionConfigError::InvalidWindow);
        }
        Ok(Self(value))
    }
    pub fn duration(self) -> Duration {
        self.0
    }
}

/// Bounds candidates examined, not just rows changed. Valid range: 1–100.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionLimit(u16);
impl RetentionLimit {
    pub fn new(value: u16) -> Result<Self, RetentionConfigError> {
        if !(1..=100).contains(&value) {
            return Err(RetentionConfigError::InvalidLimit);
        }
        Ok(Self(value))
    }
    pub fn get(self) -> u16 {
        self.0
    }
}

/// Timestamp/opaque ID continuation. IDs use the shared identifier bounds.
/// A cursor is an ordering hint, never authority or a completeness certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionCursor {
    /// Database time at the first page. Freeze age eligibility for the sweep
    /// so an ongoing stream of new records cannot postpone revisits forever.
    pub sweep_started_at: SystemTime,
    pub since: SystemTime,
    pub id: RetentionRecordId,
}

#[derive(Debug, Clone)]
pub struct RetentionCommand {
    pub class: RetentionClass,
    pub window: RetentionWindow,
    pub limit: RetentionLimit,
    pub after: Option<RetentionCursor>,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

/// Returned counts cover only this committed pass. A full prefix supplies a
/// continuation hint that can lead to an empty page. Follow it even if all rows
/// were skipped, then start a new sweep so locked/unpublished work is revisited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionBatch {
    pub examined: u16,
    pub scrubbed: u16,
    pub skipped: u16,
    pub removed_bytes: u64,
    pub next: Option<RetentionCursor>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionError {
    InvalidCursor,
    CorruptRow,
    Unavailable,
}
impl fmt::Display for RetentionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "retention {self:?}")
    }
}
impl Error for RetentionError {}

pub type RetentionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RetentionBatch, RetentionError>> + Send + 'a>>;

/// Privileged database-wide maintenance; applications authorize and configure
/// callers. Changes and actor/reason audits commit atomically per bounded pass.
pub trait RetentionRepository: Send + Sync {
    fn scrub<'a>(&'a self, command: &'a RetentionCommand) -> RetentionFuture<'a>;
}
