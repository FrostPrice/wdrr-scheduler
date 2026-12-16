//! One bounded, fenced partition dispatch opportunity.

use std::{num::NonZeroU16, time::Duration};

use wdrr_scheduler_core::{
    ClaimError, ClaimOutcome, ClaimRepository, ClaimTiming, ClaimedJob, CoordinatorError,
    CoordinatorId, CoordinatorRepository, ExecutionTiming, HandoffLimits, LeaseToken, PartitionKey,
    RingPreparationError, RingPreparationOutcome, RingPreparationRepository, WorkerId,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    Claimed(Box<ClaimedJob>),
    /// The scan budget ended or a provisional head changed. Continue promptly.
    Continue,
    /// No active queue appeared in the authoritative ring walk.
    NoActiveQueue,
    /// Another coordinator owns the lease or the partition is absent.
    CoordinatorUnavailable,
    /// This fence lost authority between acquisition and preparation/claim.
    StaleCoordinator,
    /// Partition is locked or not active; retry later.
    PartitionUnavailable,
    CapacityUnavailable,
    RateUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchError {
    Coordinator(CoordinatorError),
    Preparation(RingPreparationError),
    Claim(ClaimError),
}

impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for DispatchError {}

/// Dispatches only when the caller has a ready worker and a fresh unique
/// lease token. This step never starts a provider call or charges rate slots.
#[derive(Clone, Copy)]
pub struct PartitionDispatch<'a> {
    pub coordinator: &'a dyn CoordinatorRepository,
    pub ring: &'a dyn RingPreparationRepository,
    pub claim: &'a dyn ClaimRepository,
    pub partition: &'a PartitionKey,
    pub owner: &'a CoordinatorId,
    pub coordinator_lease: Duration,
    pub visit_budget: NonZeroU16,
    pub timing: ExecutionTiming,
    pub handoff: HandoffLimits,
}

impl PartitionDispatch<'_> {
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            target = "wdrr_scheduler_runtime::dispatch",
            name = "wdrr.partition.dispatch",
            skip_all
        )
    )]
    pub async fn dispatch_once(
        &self,
        worker: &WorkerId,
        lease_token: &LeaseToken,
    ) -> Result<DispatchOutcome, DispatchError> {
        let timing = ClaimTiming::new(self.timing, self.handoff)
            .map_err(|_| DispatchError::Preparation(RingPreparationError::InvalidLimits))?;
        let Some(lease) = self
            .coordinator
            .acquire(self.partition, self.owner, self.coordinator_lease)
            .await
            .map_err(DispatchError::Coordinator)?
        else {
            return Ok(DispatchOutcome::CoordinatorUnavailable);
        };

        let prepared = self
            .ring
            .prepare(
                self.partition,
                self.owner,
                lease.fence,
                self.visit_budget,
                timing,
            )
            .await
            .map_err(DispatchError::Preparation)?;
        let candidate = match prepared {
            RingPreparationOutcome::Candidate(candidate) => candidate,
            RingPreparationOutcome::Continue => return Ok(DispatchOutcome::Continue),
            RingPreparationOutcome::NoActiveQueue => return Ok(DispatchOutcome::NoActiveQueue),
            RingPreparationOutcome::PartitionUnavailable => {
                return Ok(DispatchOutcome::PartitionUnavailable);
            }
            RingPreparationOutcome::StaleCoordinator => {
                return Ok(DispatchOutcome::StaleCoordinator);
            }
        };
        let outcome = self
            .claim
            .claim(
                self.partition,
                self.owner,
                lease.fence,
                &candidate,
                worker,
                lease_token,
                timing,
            )
            .await
            .map_err(DispatchError::Claim)?;
        Ok(match outcome {
            ClaimOutcome::Claimed(claim) => DispatchOutcome::Claimed(claim),
            ClaimOutcome::StaleCandidate | ClaimOutcome::UserRateUnavailable => {
                DispatchOutcome::Continue
            }
            ClaimOutcome::StaleCoordinator => DispatchOutcome::StaleCoordinator,
            ClaimOutcome::CapacityUnavailable => DispatchOutcome::CapacityUnavailable,
            ClaimOutcome::RateUnavailable => DispatchOutcome::RateUnavailable,
            ClaimOutcome::PartitionUnavailable => DispatchOutcome::PartitionUnavailable,
        })
    }
}
