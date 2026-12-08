//! Wire types for error operations.
use serde::Serialize;
use utoipa::ToSchema;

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
