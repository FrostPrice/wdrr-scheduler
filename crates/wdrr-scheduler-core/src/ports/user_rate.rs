use crate::{ActorId, ErrorCode, InspectionFuture, UserRateKey, UserRateLimit};
use std::{error::Error, fmt, future::Future, pin::Pin, time::SystemTime};

pub struct UserRateCommand {
    pub key: UserRateKey,
    pub actor: ActorId,
    pub reason: ErrorCode,
    pub rate: UserRateLimit,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRateSnapshot {
    pub rate: UserRateLimit,
    pub version: u64,
    pub last_authorized_start_at: Option<SystemTime>,
    pub next_slot_at: Option<SystemTime>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserRateOutcome {
    Changed(UserRateSnapshot),
    AlreadyInRequestedState(UserRateSnapshot),
    NotFound,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserRateError {
    InvalidInterval,
    VersionExhausted,
    InconsistentState,
    Unavailable,
}
impl fmt::Display for UserRateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidInterval => "shared user rate update exceeds timestamp bounds",
            Self::VersionExhausted => "shared user rate policy version is exhausted",
            Self::InconsistentState => "shared user rate state is inconsistent",
            Self::Unavailable => "shared user rate update unavailable",
        })
    }
}
impl Error for UserRateError {}
pub type UserRateFuture<'a> =
    Pin<Box<dyn Future<Output = Result<UserRateOutcome, UserRateError>> + Send + 'a>>;

/// Application-authorized interval changes for one existing exact shared key.
/// A matching current value is a no-op. An absent row is never created.
/// All partitions sharing the key observe the new version; an older unstarted
/// claim must decline and redispatch. FIFO, leases and provider policy remain.
/// Applications must authorize this key independently of partition permissions.
pub trait UserRateRepository: Send + Sync {
    fn set_user_rate<'a>(&'a self, command: &'a UserRateCommand) -> UserRateFuture<'a>;
}
/// Point reads of stored policy; no row locks or authorization to execute jobs.
pub trait UserRateInspectionRepository: Send + Sync {
    fn user_rate<'a>(
        &'a self,
        key: &'a UserRateKey,
    ) -> InspectionFuture<'a, Option<UserRateSnapshot>>;
}
