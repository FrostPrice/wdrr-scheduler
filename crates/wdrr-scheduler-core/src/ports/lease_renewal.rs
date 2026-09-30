use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, SystemTime};

use crate::StartedAttempt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseRenewalOutcome {
    Renewed { expires_at: SystemTime },
    Unchanged { expires_at: SystemTime },
    StaleLease,
    NotStarted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseRenewalError {
    InvalidDuration,
    InconsistentState,
    Unavailable,
}

impl Display for LeaseRenewalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDuration => f.write_str("invalid lease renewal duration"),
            Self::InconsistentState => f.write_str("inconsistent durable lease state"),
            Self::Unavailable => f.write_str("lease renewal unavailable"),
        }
    }
}

impl Error for LeaseRenewalError {}

pub type LeaseRenewalFuture<'a> =
    Pin<Box<dyn Future<Output = Result<LeaseRenewalOutcome, LeaseRenewalError>> + Send + 'a>>;

/// Extends a started attempt's current lease, never beyond the maximum
/// lifetime recorded at claim or the business deadline.
pub trait LeaseRenewalRepository: Send + Sync {
    fn renew<'a>(
        &'a self,
        attempt: &'a StartedAttempt,
        duration: Duration,
    ) -> LeaseRenewalFuture<'a>;
}
