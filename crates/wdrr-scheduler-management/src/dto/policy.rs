//! Wire types for policy operations.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum UserRateScope {
    Provider,
    Tenant,
    Namespace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChangeState {
    Changed,
    AlreadyInRequestedState,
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
