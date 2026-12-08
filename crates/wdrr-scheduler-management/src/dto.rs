//! Transport-only wire DTOs. Serde and Utoipa describe the same serialized shapes.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PartitionMode {
    Active,
    Paused,
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UserRateScope {
    Provider,
    Tenant,
    Namespace,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ApiErrorCode {
    InvalidRequest,
    Unauthenticated,
    Forbidden,
    NotFound,
    MethodNotAllowed,
    UnsupportedMediaType,
    PayloadTooLarge,
    InconsistentState,
    Unavailable,
    PartitionDraining,
    PartitionPaused,
    ExceedsMaximumWeight,
    ExceedsProviderConcurrency,
    UnstartedCapacityBusy,
    BelowUnstartedCap,
    VersionExhausted,
    StaleTransitionVersion,
    NotRetryWait,
    NotDue,
    Incomplete,
    ExceedsLimits,
    Leased,
    AlreadyTerminal,
    NotQueueHead,
    CancellationRequested,
    BusinessDeadlineElapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChangeState {
    Changed,
    AlreadyInRequestedState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobState {
    Pending,
    Leased,
    RetryWait,
    Succeeded,
    Failed,
    Expired,
    Cancelled,
    Sidelined,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PublicationState {
    Pending,
    Claimed,
    ClaimExpired,
    Published,
    GenerationExhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RetryWakeState {
    Woken,
    AlreadyReady,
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

#[derive(Debug, Serialize, ToSchema, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct ErrorDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1, maximum = 2147483647, format = "int32", nullable = false)]
    pub maximum: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 0, maximum = 2147483647, format = "int32", nullable = false)]
    pub unstarted: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(pattern = "^(0|[1-9][0-9]*)$", nullable = false)]
    pub current_transition_version: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ErrorObject {
    pub code: ApiErrorCode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub details: Option<ErrorDetails>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = Error)]
pub(crate) struct ErrorResponse {
    pub error: ErrorObject,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Outcome {
    pub outcome: ChangeState,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RatePolicy {
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub start_interval_us: String,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub version: String,
    #[schema(format = "date-time", required = true)]
    pub last_authorized_start_at: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub next_slot_at: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapacityPolicy {
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_in_flight: u32,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_unstarted: u32,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub in_flight: u32,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub unstarted: u32,
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub version: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RateOutcome {
    pub outcome: ChangeState,
    pub policy: RatePolicy,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CapacityOutcome {
    pub outcome: ChangeState,
    pub policy: CapacityPolicy,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PauseRequest {
    pub paused: bool,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct DrainRequest {
    pub draining: bool,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct HoldRequest {
    pub held: bool,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct WeightRequest {
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub weight: u32,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderRateRequest {
    /// Decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub start_interval_us: String,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderConcurrencyRequest {
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_in_flight: u32,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UnstartedCapacityRequest {
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub max_unstarted: u32,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobLease {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub worker: String,
    #[schema(format = "date-time")]
    pub expires_at: String,
    #[schema(format = "date-time")]
    pub handoff_expires_at: String,
    #[schema(format = "date-time", required = true)]
    pub max_expires_at: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub attempt_started_at: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub id: String,
    pub partition: PartitionKey,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub effective_user: String,
    #[schema(pattern = "^[1-9][0-9]*$")]
    pub sequence: String,
    #[schema(minimum = 1, maximum = 2147483647, format = "int32")]
    pub cost: u32,
    pub state: JobState,
    #[schema(format = "date-time")]
    pub admitted_at: String,
    #[schema(format = "date-time")]
    pub ready_at: String,
    #[schema(format = "date-time")]
    pub expires_at: String,
    #[schema(minimum = 0, maximum = 2147483647, format = "int32")]
    pub attempt_count: u32,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub transition_version: String,
    pub cancellation_requested: bool,
    pub is_queue_head: bool,
    #[schema(required = true)]
    pub lease: Option<JobLease>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delivery {
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub id: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub job_id: String,
    #[schema(pattern = "^[1-9][0-9]*$")]
    pub transition_version: String,
    /// Validated identifier; UTF-8 encoding must fit 255 bytes.
    #[schema(min_length = 1, max_length = 255)]
    pub event_type: String,
    #[schema(minimum = 1, maximum = 65535, format = "int32")]
    pub payload_version: u16,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub body_size: String,
    #[schema(format = "date-time")]
    pub created_at: String,
    #[schema(format = "date-time", required = true)]
    pub published_at: Option<String>,
    #[schema(format = "date-time", required = true)]
    pub claim_expires_at: Option<String>,
    #[schema(format = "date-time")]
    pub observed_at: String,
    pub publication_state: PublicationState,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobDeliveries {
    #[schema(max_items = 100)]
    pub deliveries: Vec<Delivery>,
    #[schema(pattern = "^[1-9][0-9]*$", required = true)]
    pub next_after_transition_version: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetryWakeRequest {
    /// Observed retry lifecycle version, at most 9223372036854775807.
    #[schema(pattern = "^[1-9][0-9]*$")]
    pub expected_transition_version: String,
    /// Required sanitized audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RetryWakeResult {
    pub outcome: RetryWakeState,
    #[schema(format = "date-time")]
    pub ready_at: String,
    #[schema(format = "date-time", required = true)]
    pub previous_ready_at: Option<String>,
}

impl Outcome {
    pub(crate) fn new(changed: bool) -> Self {
        Self {
            outcome: ChangeState::from_changed(changed),
        }
    }
}
impl ChangeState {
    pub(crate) fn from_changed(changed: bool) -> Self {
        if changed {
            Self::Changed
        } else {
            Self::AlreadyInRequestedState
        }
    }
}
impl ErrorDetails {
    pub(crate) fn maximum(value: u32) -> Self {
        Self {
            maximum: Some(value),
            ..Self::default()
        }
    }
    pub(crate) fn unstarted(value: u32) -> Self {
        Self {
            unstarted: Some(value),
            ..Self::default()
        }
    }
    pub(crate) fn current_version(value: u64) -> Self {
        Self {
            current_transition_version: Some(value.to_string()),
            ..Self::default()
        }
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobLifecycleRequest {
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CancellationState {
    Cancelled,
    AlreadyCancelled,
    Requested,
    AlreadyRequested,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancellationResult {
    pub outcome: CancellationState,
    #[schema(required = true)]
    pub delivery_id: Option<String>,
    #[schema(pattern = "^[1-9][0-9]*$", required = true)]
    pub transition_version: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExpiryState {
    Expired,
    AlreadyExpired,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobExpiryResult {
    pub outcome: ExpiryState,
    pub delivery_id: String,
    #[schema(pattern = "^[1-9][0-9]*$")]
    pub transition_version: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutboxCursor {
    #[schema(format = "date-time")]
    pub created_at: String,
    pub delivery_id: String,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutboxBacklog {
    pub deliveries: Vec<Delivery>,
    /// A full-page continuation hint; the next page may be empty.
    #[schema(required = true)]
    pub next_after: Option<OutboxCursor>,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutboxHealth {
    #[schema(minimum = 1, maximum = 1000)]
    pub sample_limit: u16,
    #[schema(format = "date-time")]
    pub observed_at: String,
    #[schema(minimum = 0, maximum = 1000)]
    pub sampled_count: u16,
    /// Entire backlog fit in this sample; false means counts describe a prefix.
    pub complete: bool,
    #[schema(format = "date-time", required = true)]
    pub oldest_created_at: Option<String>,
    #[schema(minimum = 0, maximum = 1000)]
    pub ready_to_claim: u16,
    #[schema(minimum = 0, maximum = 1000)]
    pub claimed: u16,
    #[schema(minimum = 0, maximum = 1000)]
    pub generation_exhausted: u16,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueReconciliation {
    #[schema(minimum = 1, maximum = 1000)]
    pub limit: u16,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub stored_pending: String,
    #[schema(pattern = "^[1-9][0-9]*$", required = true)]
    pub stored_head_sequence: Option<String>,
    /// Includes the lookahead row when incomplete; not an exact total.
    #[schema(minimum = 0, maximum = 1001)]
    pub observed_pending: u16,
    #[schema(pattern = "^[1-9][0-9]*$", required = true)]
    pub observed_head_sequence: Option<String>,
    pub complete: bool,
    pub head_matches: bool,
    #[schema(required = true)]
    pub pending_matches: Option<bool>,
    pub is_consistent: bool,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionReconciliation {
    #[schema(minimum = 1, maximum = 1000)]
    pub limit: u16,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub stored_pending: String,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub stored_in_flight: String,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub stored_unstarted: String,
    #[schema(minimum = 0, maximum = 1001)]
    pub observed_pending: u16,
    #[schema(minimum = 0, maximum = 1001)]
    pub observed_in_flight: u16,
    #[schema(minimum = 0, maximum = 1001)]
    pub observed_unstarted: u16,
    pub complete: bool,
    #[schema(required = true)]
    pub pending_matches: Option<bool>,
    #[schema(required = true)]
    pub in_flight_matches: Option<bool>,
    #[schema(required = true)]
    pub unstarted_matches: Option<bool>,
    pub is_consistent: bool,
}
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct RepairRequest {
    #[schema(minimum = 1, maximum = 1000)]
    pub limit: u16,
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RepairState {
    Repaired,
    AlreadyCorrect,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueRepairValues {
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub pending: String,
    #[schema(pattern = "^[1-9][0-9]*$", required = true)]
    pub head: Option<String>,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionCounterValues {
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub pending: String,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub in_flight: String,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub unstarted: String,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueRepairResult {
    pub outcome: RepairState,
    #[schema(required = true)]
    pub previous: Option<QueueRepairValues>,
    #[schema(required = true)]
    pub corrected: Option<QueueRepairValues>,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartitionRepairResult {
    pub outcome: RepairState,
    #[schema(required = true)]
    pub previous: Option<PartitionCounterValues>,
    #[schema(required = true)]
    pub corrected: Option<PartitionCounterValues>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct GlobalCapacityReconciliation {
    #[schema(minimum = 1, maximum = 1000)]
    pub limit: u16,
    #[schema(pattern = "^(0|[1-9][0-9]*)$")]
    pub stored_pending: String,
    /// Includes one lookahead when incomplete; not an exact global total.
    #[schema(minimum = 0, maximum = 1001)]
    pub observed_pending: u16,
    pub complete: bool,
    #[schema(required = true)]
    pub pending_matches: Option<bool>,
    pub is_consistent: bool,
}
#[derive(Debug, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct GlobalCapacityRepairResult {
    pub outcome: RepairState,
    #[schema(required = true, pattern = "^(0|[1-9][0-9]*)$")]
    pub previous: Option<String>,
    #[schema(required = true, pattern = "^(0|[1-9][0-9]*)$")]
    pub corrected: Option<String>,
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

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct UserRateRequest {
    /// Canonical positive decimal PostgreSQL integer, at most 9223372036854775807.
    #[schema(max_length = 19, pattern = "^[1-9][0-9]*$")]
    pub start_interval_us: String,
    /// Required application audit reason code.
    #[schema(min_length = 1, max_length = 255)]
    pub reason: String,
}
