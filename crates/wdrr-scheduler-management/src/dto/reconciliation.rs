//! Wire types for reconciliation operations.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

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
