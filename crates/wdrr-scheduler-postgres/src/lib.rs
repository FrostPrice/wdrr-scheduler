//! PostgreSQL migrations and durable adapters for the WDRR scheduler core.

mod admission;
mod attempt_start;
mod cancellation;
mod capacity_provisioning;
mod claim;
mod completion;
mod coordinator;
mod counter_repair;
mod decline;
mod exhausted_lease_recovery;
mod expiry;
mod handoff_recovery;
mod head_repair;
mod inspection;
mod insufficient_window_recovery;
mod lease_renewal;
mod leased_cancellation_recovery;
mod leased_expiry;
mod outbox_delivery;
mod outbox_dispatch;
mod partition_pause;
mod provider_concurrency;
mod provider_rate;
mod provisioning;
mod queue_hold;
mod queue_repair;
mod queue_weight;
mod reconciliation;
mod retry;
mod retry_wake;
mod ring;
mod started_lease_recovery;
mod transaction_retry;
mod unstarted_capacity;

pub use admission::{PostgresAdmissionRepository, migrate as migrate_postgres};
pub use attempt_start::PostgresAttemptStartRepository;
pub use cancellation::PostgresCancellationRepository;
pub use capacity_provisioning::{GlobalCapacityProvision, PostgresCapacityProvisioner};
pub use claim::PostgresClaimRepository;
pub use completion::PostgresTerminalCompletionRepository;
pub use completion::PostgresTerminalCompletionRepository as PostgresSuccessCompletionRepository;
pub use completion::PostgresTerminalCompletionRepository as PostgresFailureCompletionRepository;
pub use coordinator::PostgresCoordinatorRepository;
pub use counter_repair::PostgresCounterRepairRepository;
pub use decline::PostgresDeclineRepository;
pub use exhausted_lease_recovery::PostgresExhaustedLeaseRecoveryRepository;
pub use expiry::PostgresExpiryRepository;
pub use handoff_recovery::PostgresHandoffRecoveryRepository;
pub use head_repair::PostgresHeadRepairRepository;
pub use inspection::PostgresInspectionRepository;
pub use insufficient_window_recovery::PostgresInsufficientWindowRecoveryRepository;
pub use lease_renewal::PostgresLeaseRenewalRepository;
pub use leased_cancellation_recovery::PostgresLeasedCancellationRecoveryRepository;
pub use leased_expiry::PostgresLeasedExpiryRepository;
pub use outbox_dispatch::{OutboxDispatchError, OutboxDispatchOutcome, PostgresOutboxDispatcher};
pub use partition_pause::PostgresPartitionPauseRepository;
pub use partition_pause::PostgresPartitionPauseRepository as PostgresPartitionDrainRepository;
pub use provider_concurrency::PostgresProviderConcurrencyRepository;
pub use provider_rate::PostgresProviderRateRepository;
pub use provisioning::{
    PartitionProvision, PostgresPartitionProvisioner, ProvisionError, ProvisionOutcome,
};
pub use queue_hold::PostgresQueueHoldRepository;
pub use queue_repair::PostgresQueueRepairRepository;
pub use queue_weight::PostgresQueueWeightRepository;
pub use reconciliation::PostgresReconciliationRepository;
pub use retry::PostgresRetryRepository;
pub use retry_wake::PostgresRetryWakeRepository;
pub use ring::PostgresRingPreparationRepository;
pub use started_lease_recovery::PostgresStartedLeaseRecoveryRepository;
pub use transaction_retry::{TransactionRetryJitter, TransactionRetryPolicy};

pub use unstarted_capacity::PostgresUnstartedCapacityRepository;

mod retention;
pub use retention::PostgresRetentionRepository;
