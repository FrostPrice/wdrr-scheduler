use crate::{ActorId, ErrorCode, InspectionFuture, PartitionKey, ProviderRateLimit};
use std::{error::Error, fmt, future::Future, pin::Pin, time::SystemTime};

pub struct ProviderRateCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub rate: ProviderRateLimit,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRateSnapshot {
    pub rate: ProviderRateLimit,
    pub version: u64,
    pub last_authorized_start_at: Option<SystemTime>,
    pub next_slot_at: Option<SystemTime>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderRateOutcome {
    Changed(ProviderRateSnapshot),
    AlreadyInRequestedState(ProviderRateSnapshot),
    NotFound,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderRateError {
    InvalidInterval,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}
impl fmt::Display for ProviderRateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidInterval => "provider rate update exceeds timestamp bounds",
            Self::VersionExhausted => "provider rate policy version is exhausted",
            Self::InconsistentState => "provider rate state is inconsistent",
            Self::Unavailable => "provider rate update unavailable",
        })
    }
}
impl Error for ProviderRateError {}
pub type ProviderRateFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ProviderRateOutcome, ProviderRateError>> + Send + 'a>>;

/// Application-authorized, audited interval changes under the partition lock.
/// A matching current value is a no-op. Concurrency and user rates are retained.
pub trait ProviderRateRepository: Send + Sync {
    fn set_provider_rate<'a>(&'a self, command: &'a ProviderRateCommand) -> ProviderRateFuture<'a>;
}
/// Point reads of stored policy; no row locks or authorization to execute jobs.
pub trait ProviderRateInspectionRepository: Send + Sync {
    fn provider_rate<'a>(
        &'a self,
        partition: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<ProviderRateSnapshot>>;
}
