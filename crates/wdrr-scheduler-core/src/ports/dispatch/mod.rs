//! Dispatch contracts.

mod attempt_start;
mod claim;
mod coordinator;
mod decline;
mod lease_renewal;
mod ring;

pub use attempt_start::{
    AttemptStartBlock, AttemptStartError, AttemptStartFuture, AttemptStartOutcome,
    AttemptStartRepository,
};
pub use claim::{ClaimError, ClaimFuture, ClaimOutcome, ClaimRepository};
pub use coordinator::{
    CoordinatorError, CoordinatorFuture, CoordinatorLease, CoordinatorRepository,
};
pub use decline::{DeclineError, DeclineFuture, DeclineOutcome, DeclineRepository};
pub use lease_renewal::{
    LeaseRenewalError, LeaseRenewalFuture, LeaseRenewalOutcome, LeaseRenewalRepository,
};
pub use ring::{
    PreparedHead, RingPreparationError, RingPreparationFuture, RingPreparationOutcome,
    RingPreparationRepository,
};
