//! PostgreSQL migrations and durable adapters for the WDRR scheduler core.

mod admission;
mod audit_reporting;
mod capacity_provisioning;
mod counter_repair;
mod dispatch;
mod display_alias;
mod inspection;
mod lifecycle;
mod outbox;
mod partition;
mod provisioning;
mod queue;
mod rate_slot;
mod reconciliation;
mod recovery;
mod retention;
mod timestamp;
mod transaction_retry;
mod user_rate;

pub use admission::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use audit_reporting::PostgresAuditReportingRepository;
pub use capacity_provisioning::{GlobalCapacityProvision, PostgresCapacityProvisioner};
pub use counter_repair::PostgresCounterRepairRepository;
pub use dispatch::{
    PostgresAttemptStartRepository, PostgresClaimRepository, PostgresCoordinatorRepository,
    PostgresDeclineRepository, PostgresLeaseRenewalRepository, PostgresRingPreparationRepository,
};
pub use display_alias::PostgresDisplayAliasRepository;
pub use inspection::PostgresInspectionRepository;
pub use lifecycle::{
    PostgresCancellationRepository, PostgresExpiryRepository, PostgresRetryRepository,
    PostgresRetryWakeRepository, PostgresTerminalCompletionRepository,
    PostgresTerminalCompletionRepository as PostgresSuccessCompletionRepository,
    PostgresTerminalCompletionRepository as PostgresFailureCompletionRepository,
};
pub use outbox::{OutboxDispatchError, OutboxDispatchOutcome, PostgresOutboxDispatcher};
pub use partition::{
    PostgresPartitionPauseRepository,
    PostgresPartitionPauseRepository as PostgresPartitionDrainRepository,
    PostgresProviderConcurrencyRepository, PostgresProviderRateRepository,
    PostgresUnstartedCapacityRepository,
};
pub use provisioning::{
    PartitionProvision, PostgresPartitionProvisioner, ProvisionError, ProvisionOutcome,
};
pub use queue::{
    PostgresHeadRepairRepository, PostgresQueueHoldRepository, PostgresQueueRepairRepository,
    PostgresQueueWeightRepository,
};
pub use reconciliation::PostgresReconciliationRepository;
pub use recovery::{
    PostgresExhaustedLeaseRecoveryRepository, PostgresHandoffRecoveryRepository,
    PostgresInsufficientWindowRecoveryRepository, PostgresLeasedCancellationRecoveryRepository,
    PostgresLeasedExpiryRepository, PostgresStartedLeaseRecoveryRepository,
};
pub use transaction_retry::{TransactionRetryJitter, TransactionRetryPolicy};
pub use wdrr_scheduler_core::DisplayAliasUpdate;

pub use user_rate::PostgresUserRateRepository;

pub use retention::PostgresRetentionRepository;
