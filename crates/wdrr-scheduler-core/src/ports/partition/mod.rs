//! Partition contracts.

mod concurrency;
mod eligibility;
mod health;
mod mode;
mod rate;
mod unstarted_capacity;
mod wake;

pub use concurrency::{
    ProviderConcurrencyCommand, ProviderConcurrencyError, ProviderConcurrencyFuture,
    ProviderConcurrencyInspectionRepository, ProviderConcurrencyOutcome,
    ProviderConcurrencyRepository, ProviderConcurrencySnapshot,
};
pub use eligibility::{
    EligibilityBlockCount, EligibilityLimit, EligibilityLimitError, PartitionEligibility,
    PartitionEligibilityInspectionRepository,
};
pub use health::{
    CoordinatorStatus, PartitionDispatchBlock, PartitionHealth, PartitionHealthInspectionRepository,
};
pub use mode::{
    PartitionDrainCommand, PartitionDrainOutcome, PartitionDrainRepository, PartitionPauseCommand,
    PartitionPauseOutcome, PartitionPauseRepository,
};
pub use rate::{
    ProviderRateCommand, ProviderRateError, ProviderRateFuture, ProviderRateInspectionRepository,
    ProviderRateOutcome, ProviderRateRepository, ProviderRateSnapshot,
};
pub use unstarted_capacity::{
    UnstartedCapacityCommand, UnstartedCapacityError, UnstartedCapacityFuture,
    UnstartedCapacityInspectionRepository, UnstartedCapacityOutcome, UnstartedCapacityRepository,
    UnstartedCapacitySnapshot,
};
pub use wake::{PartitionWakeHint, PartitionWakeInspectionRepository};
