use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;

use crate::{ClaimedJob, StartedAttempt};

/// A refusal does not release the claim. The worker must use the later
/// fenced decline transition, or recovery must expire its handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStartBlock {
    PartitionMode,
    QueueHeld,
    /// Queue repair discarded the visit behind this current handoff.
    /// Decline it promptly without restoring credit, even if it is head again.
    DisplacedHandoff,
    ProviderRate,
    UserRate,
    PolicyChanged,
    Cancellation,
    BusinessDeadline,
    HandoffExpired,
    LeaseBudget,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptStartOutcome {
    Started(Box<StartedAttempt>),
    /// The same lease already has a committed attempt marker. Never call the
    /// provider from an ambiguous retry of attempt start.
    AlreadyStarted,
    StaleLease,
    Blocked(AttemptStartBlock),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStartError {
    /// The current policy would produce a slot outside UTC years 0001–9999.
    RateSlotOutOfRange,
    InconsistentState,
    Unavailable,
}

impl Display for AttemptStartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RateSlotOutOfRange => f.write_str("attempt rate slot outside exportable range"),
            Self::InconsistentState => f.write_str("inconsistent durable attempt state"),
            Self::Unavailable => f.write_str("attempt start unavailable"),
        }
    }
}

impl Error for AttemptStartError {}

pub type AttemptStartFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AttemptStartOutcome, AttemptStartError>> + Send + 'a>>;

/// Charges both durable start-rate slots and records the attempt marker
/// before returning a handler input. A claim by itself cannot start a call.
pub trait AttemptStartRepository: Send + Sync {
    fn start<'a>(&'a self, claim: &'a ClaimedJob) -> AttemptStartFuture<'a>;
}
