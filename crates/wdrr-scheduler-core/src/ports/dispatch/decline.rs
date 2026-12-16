use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;

use crate::ClaimedJob;

/// A decline is valid only before the attempt marker is committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclineOutcome {
    Declined {
        truncated_credit: u64,
    },
    StaleLease,
    AlreadyStarted,
    /// The application requested cancellation; keep the lease for its
    /// terminal recovery path instead of returning a nonclaimable head.
    CancellationRequested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclineError {
    InconsistentState,
    Unavailable,
}

impl Display for DeclineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InconsistentState => f.write_str("inconsistent durable decline state"),
            Self::Unavailable => f.write_str("decline unavailable"),
        }
    }
}

impl Error for DeclineError {}

pub type DeclineFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DeclineOutcome, DeclineError>> + Send + 'a>>;

/// Returns an unstarted lease to its FIFO position and releases its reservations.
pub trait DeclineRepository: Send + Sync {
    fn decline<'a>(&'a self, claim: &'a ClaimedJob) -> DeclineFuture<'a>;
}
