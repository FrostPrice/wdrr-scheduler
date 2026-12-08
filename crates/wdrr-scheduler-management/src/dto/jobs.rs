//! Wire types for jobs operations.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::PartitionKey;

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
