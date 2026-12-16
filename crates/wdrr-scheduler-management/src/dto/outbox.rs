//! Wire types for outbox operations.
use serde::Serialize;
use utoipa::ToSchema;

use super::Delivery;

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
    /// Reusable unclaimed deliveries created after the database observation.
    #[schema(minimum = 0, maximum = 1000)]
    pub not_yet_eligible: u16,
    #[schema(minimum = 0, maximum = 1000)]
    pub claimed: u16,
    #[schema(minimum = 0, maximum = 1000)]
    pub generation_exhausted: u16,
}
