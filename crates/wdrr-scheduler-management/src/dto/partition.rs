//! Wire types for partition operations.
use serde::Serialize;
use utoipa::ToSchema;

use super::UserRateScope;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PartitionMode {
    Active,
    Paused,
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum HeadState {
    Pending,
    Leased,
    RetryWait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CoordinatorStatus {
    Unowned,
    Live,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PartitionDispatchBlock {
    Paused,
    NoPendingWork,
    ProviderConcurrency,
    UnstartedCapacity,
    ProviderRate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum QueueDispatchBlock {
    PartitionInactive,
    QueueHeld,
    Empty,
    HeadLeased,
    NotYetAvailable,
    BusinessDeadline,
    CancellationRequested,
    ProviderConcurrency,
    UnstartedCapacity,
    ProviderRate,
    UserRate,
    UserRatePolicyMismatch,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionKey {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub provider: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionSummary {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub namespace: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub tenant: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub provider: String,
    #[schema(min_length = 1, max_length = 255)]
    pub display_alias: Option<String>,
    pub mode: PartitionMode,
    pub user_rate_scope: UserRateScope,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^(0|[1-9][0-9]*)$")]
    pub pending_count: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub max_pending: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub max_user_pending: String,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub in_flight: u32,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_in_flight: u32,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub unstarted: u32,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_unstarted: u32,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$", required = true)]
    pub coordinator_fence: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub coordinator_expires_at: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Head {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub id: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub sequence: String,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub cost: u32,
    pub state: HeadState,
    #[schema(format = "date-time")]
    pub ready_at: String,
    #[schema(format = "date-time")]
    pub expires_at: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Queue {
    pub partition: PartitionKey,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub effective_user: String,
    #[schema(min_length = 1, max_length = 255)]
    pub display_alias: Option<String>,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub ring_position: String,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub weight: u32,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^(0|[1-9][0-9]*)$")]
    pub deficit: String,
    pub visit_funded: bool,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^(0|[1-9][0-9]*)$")]
    pub pending_count: String,
    pub held: bool,
    #[schema(required = true)]
    pub head: Option<Head>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionHealth {
    pub partition: PartitionSummary,
    #[schema(format = "date-time")]
    pub observed_at: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255, required = true)]
    pub coordinator_owner: Option<String>,
    pub coordinator_status: CoordinatorStatus,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub provider_start_interval_us: String,
    #[schema(format = "date-time", required = true)]
    pub provider_next_slot_at: Option<String>,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub provider_rate_version: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub provider_concurrency_version: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub unstarted_capacity_version: String,
    pub dispatch_blockers: Vec<PartitionDispatchBlock>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActiveQueues {
    #[schema(format = "date-time")]
    pub observed_at: String,
    pub queues: Vec<Queue>,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$", required = true)]
    pub next_after_ring_position: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueDispatch {
    pub queue: Queue,
    #[schema(format = "date-time")]
    pub observed_at: String,
    pub partition_mode: PartitionMode,
    pub user_rate_scope: UserRateScope,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub provider_start_interval_us: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub user_start_interval_us: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$", required = true)]
    pub stored_user_start_interval_us: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub provider_next_slot_at: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub user_next_allowed_at: Option<String>,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub in_flight: u32,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_in_flight: u32,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub unstarted: u32,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_unstarted: u32,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub quantum: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub max_deficit: String,
    pub blockers: Vec<QueueDispatchBlock>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct EligibilityBlockCount {
    pub blocker: QueueDispatchBlock,
    #[schema(minimum = 1, maximum = 1000)]
    pub count: u16,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionEligibility {
    pub observed_at: String,
    #[schema(minimum = 1, maximum = 1000)]
    pub sample_limit: u16,
    #[schema(minimum = 0, maximum = 1000)]
    pub sampled_count: u16,
    pub complete: bool,
    #[schema(minimum = 0, maximum = 1000)]
    pub eligible_count: u16,
    /// Counts overlap; incomplete samples are not partition totals.
    pub blockers: Vec<EligibilityBlockCount>,
    #[schema(required = true, format = "date-time")]
    pub oldest_eligible_ready_at: Option<String>,
    /// Time since persisted readiness, not continuously eligible time.
    #[schema(required = true, pattern = "^(0|[1-9][0-9]*)$")]
    pub oldest_eligible_ready_age_us: Option<String>,
}
