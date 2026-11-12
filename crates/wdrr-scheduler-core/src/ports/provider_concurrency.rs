use crate::{ActorId, ErrorCode, InspectionFuture, PartitionKey};
use std::{error::Error, fmt, future::Future, num::NonZeroU32, pin::Pin};

/// Application-authorized setter; the unstarted cap is retained.
pub struct ProviderConcurrencyCommand {
    pub partition: PartitionKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub max_in_flight: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderConcurrencySnapshot {
    pub max_in_flight: NonZeroU32,
    pub max_unstarted: NonZeroU32,
    pub in_flight: u32,
    pub unstarted: u32,
    pub version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderConcurrencyOutcome {
    Changed(ProviderConcurrencySnapshot),
    AlreadyInRequestedState(ProviderConcurrencySnapshot),
    BelowUnstartedCap { minimum: NonZeroU32 },
    NotFound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderConcurrencyError {
    InvalidLimit,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}
impl fmt::Display for ProviderConcurrencyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimit => "provider concurrency exceeds database limits",
            Self::VersionExhausted => "provider concurrency version exhausted",
            Self::InconsistentState => "provider concurrency state inconsistent",
            Self::Unavailable => "provider concurrency unavailable",
        })
    }
}
impl Error for ProviderConcurrencyError {}
pub type ProviderConcurrencyFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<ProviderConcurrencyOutcome, ProviderConcurrencyError>>
            + Send
            + 'a,
    >,
>;

/// Changes the ceiling without revoking reservations; current usage may exceed
/// a decreased ceiling. New claims wait for usage to fall below it.
pub trait ProviderConcurrencyRepository: Send + Sync {
    fn set_concurrency<'a>(
        &'a self,
        command: &'a ProviderConcurrencyCommand,
    ) -> ProviderConcurrencyFuture<'a>;
}

/// Read-only observations never authorize a reservation or provider start.
pub trait ProviderConcurrencyInspectionRepository: Send + Sync {
    fn provider_concurrency<'a>(
        &'a self,
        partition: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<ProviderConcurrencySnapshot>>;
}
