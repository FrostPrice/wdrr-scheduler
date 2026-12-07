//! Independent reporting delivery; these values never authorize job execution.
use crate::{ActorId, AuditDestinationId, AuditSourceId, ErrorCode};
use std::{
    error::Error,
    fmt,
    future::Future,
    num::{NonZeroU16, NonZeroU64, NonZeroUsize},
    pin::Pin,
    time::{Duration, SystemTime},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditValueError {
    InvalidId,
    InvalidLimit,
    InvalidLease,
    EmptyBody,
    BodyTooLarge,
    InvalidUtf8,
}
impl fmt::Display for AuditValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidId => "audit identity or generation must be positive and fit BIGINT",
            Self::InvalidLimit => "invalid audit reporting limit",
            Self::InvalidLease => {
                "audit export lease must be positive whole microseconds within 24 hours"
            }
            Self::EmptyBody => "audit record body is empty",
            Self::BodyTooLarge => "audit record body exceeds its byte limit",
            Self::InvalidUtf8 => "audit record body is not UTF-8",
        })
    }
}
impl Error for AuditValueError {}
macro_rules! positive_bigint {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(NonZeroU64);
        impl $name {
            pub fn new(value: u64) -> Result<Self, AuditValueError> {
                if value > i64::MAX as u64 {
                    return Err(AuditValueError::InvalidId);
                }
                Ok(Self(
                    NonZeroU64::new(value).ok_or(AuditValueError::InvalidId)?,
                ))
            }
            pub fn get(self) -> u64 {
                self.0.get()
            }
        }
    };
}
positive_bigint!(AuditId);
positive_bigint!(AuditGeneration);
/// One logical source and destination. Binding is create-only, not sink authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditExportIdentity {
    pub source: AuditSourceId,
    pub destination: AuditDestinationId,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditBackfillLimit(NonZeroU16);
impl AuditBackfillLimit {
    pub const MAX: u16 = 1000;
    pub fn new(limit: u16) -> Result<Self, AuditValueError> {
        if limit > Self::MAX {
            return Err(AuditValueError::InvalidLimit);
        }
        Ok(Self(
            NonZeroU16::new(limit).ok_or(AuditValueError::InvalidLimit)?,
        ))
    }
    pub fn get(self) -> u16 {
        self.0.get()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditRecordLimit(NonZeroUsize);
impl AuditRecordLimit {
    pub const MAX_BYTES: usize = 1_048_576;
    pub fn new(bytes: usize) -> Result<Self, AuditValueError> {
        if bytes > Self::MAX_BYTES {
            return Err(AuditValueError::InvalidLimit);
        }
        Ok(Self(
            NonZeroUsize::new(bytes).ok_or(AuditValueError::InvalidLimit)?,
        ))
    }
    pub fn get(self) -> usize {
        self.0.get()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditExportLease(Duration);
impl AuditExportLease {
    pub const MAX: Duration = Duration::from_secs(24 * 60 * 60);
    pub fn new(duration: Duration) -> Result<Self, AuditValueError> {
        if duration.is_zero()
            || duration > Self::MAX
            || !duration.subsec_nanos().is_multiple_of(1000)
        {
            return Err(AuditValueError::InvalidLease);
        }
        Ok(Self(duration))
    }
    pub fn duration(self) -> Duration {
        self.0
    }
}
/// Bounded versioned UTF-8. Core does not parse or validate a backend's wire schema.
/// PostgreSQL version one is explicit audit JSON; source adapters own correctness.
#[derive(Clone, PartialEq, Eq)]
pub struct AuditRecord {
    id: AuditId,
    created_at: SystemTime,
    schema_version: NonZeroU16,
    body: Vec<u8>,
}
impl AuditRecord {
    pub fn new(
        id: AuditId,
        created_at: SystemTime,
        schema_version: NonZeroU16,
        body: Vec<u8>,
        limit: AuditRecordLimit,
    ) -> Result<Self, AuditValueError> {
        if body.is_empty() {
            return Err(AuditValueError::EmptyBody);
        }
        if body.len() > limit.get() {
            return Err(AuditValueError::BodyTooLarge);
        }
        std::str::from_utf8(&body).map_err(|_| AuditValueError::InvalidUtf8)?;
        Ok(Self {
            id,
            created_at,
            schema_version,
            body,
        })
    }
    pub fn id(&self) -> AuditId {
        self.id
    }
    pub fn created_at(&self) -> SystemTime {
        self.created_at
    }
    pub fn schema_version(&self) -> NonZeroU16 {
        self.schema_version
    }
    pub fn body(&self) -> &[u8] {
        &self.body
    }
}
impl fmt::Debug for AuditRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuditRecord")
            .field("id", &self.id)
            .field("created_at", &self.created_at)
            .field("schema_version", &self.schema_version)
            .field("body_bytes", &self.body.len())
            .finish()
    }
}
/// Receipt metadata is not a job token or evidence of sink acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditReceipt {
    pub audit_id: AuditId,
    pub generation: AuditGeneration,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditDelivery {
    pub record: AuditRecord,
    pub receipt: AuditReceipt,
    pub lease_expires_at: SystemTime,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditBackfillReport {
    pub examined: u16,
    pub enqueued: u16,
    /// None represents the mechanical zero cursor, before the first audit.
    pub after: Option<AuditId>,
    /// Migration-frozen historical boundary, not the current greatest visible ID.
    pub through: Option<AuditId>,
    pub complete: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditReportingCommand {
    pub identity: AuditExportIdentity,
    pub actor: ActorId,
    pub reason: ErrorCode,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditReportingOutcome {
    Configured,
    AlreadyConfigured,
    IdentityConflict,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditAcknowledgement {
    Acknowledged,
    AlreadyAcknowledged,
    Stale,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditExportError {
    Unavailable,
    InconsistentState,
    NotConfigured,
    IdentityMismatch,
    RecordTooLarge { audit_id: AuditId },
}
impl fmt::Display for AuditExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "audit reporting unavailable",
            Self::InconsistentState => "audit reporting state is inconsistent",
            Self::NotConfigured => "audit reporting is not configured",
            Self::IdentityMismatch => "audit reporting identity does not match configuration",
            Self::RecordTooLarge { .. } => "audit record exceeds the configured byte limit",
        })
    }
}
impl Error for AuditExportError {}
pub type AuditReportingFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, AuditExportError>> + Send + 'a>>;
/// Trusted application-owned create-only binding, with transactional actor/reason audit.
pub trait AuditReportingRepository: Send + Sync {
    fn configure<'a>(
        &'a self,
        command: &'a AuditReportingCommand,
    ) -> AuditReportingFuture<'a, AuditReportingOutcome>;
}
/// Primary-database delivery metadata. All operations enforce the configured identity.
/// Never advance a live audit read cursor as an export acknowledgement.
pub trait AuditExportRepository: Send + Sync {
    fn backfill<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        limit: AuditBackfillLimit,
    ) -> AuditReportingFuture<'a, AuditBackfillReport>;
    /// None means nothing claimable now, not a drained/fully delivered history.
    fn claim<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        lease: AuditExportLease,
        limit: AuditRecordLimit,
    ) -> AuditReportingFuture<'a, Option<AuditDelivery>>;
    fn acknowledge<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        receipt: &'a AuditReceipt,
    ) -> AuditReportingFuture<'a, AuditAcknowledgement>;
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditSinkError {
    Unavailable,
    Conflict,
    UnsupportedVersion,
}
impl fmt::Display for AuditSinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "audit sink unavailable",
            Self::Conflict => "audit sink identity/content conflict",
            Self::UnsupportedVersion => "audit sink does not support the record version",
        })
    }
}
impl Error for AuditSinkError {}
pub type AuditSinkFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), AuditSinkError>> + Send + 'a>>;
/// External durable acceptance, invoked outside source transactions. Replays use
/// (source, audit ID). Compare immutable content; refuse conflicting duplicates.
/// Never log bodies or treat receipt metadata as evidence of sink acceptance.
pub trait AuditSink: Send + Sync {
    fn store<'a>(
        &'a self,
        identity: &'a AuditExportIdentity,
        record: &'a AuditRecord,
    ) -> AuditSinkFuture<'a>;
}
