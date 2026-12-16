use crate::{DeliveryId, DeliverySummary, InspectionFuture, InspectionPage, InspectionPageError};
use std::time::SystemTime;

/// Exclusive continuation in the unpublished outbox's creation-time order.
/// Use the timestamp and ID of the last returned delivery without rounding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxBacklogCursor {
    pub created_at: SystemTime,
    pub delivery_id: DeliveryId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxBacklogPage {
    pub after: Option<OutboxBacklogCursor>,
    limit: u16,
}
impl OutboxBacklogPage {
    pub const MAX_LIMIT: u16 = InspectionPage::MAX_LIMIT;
    pub fn new(
        after: Option<OutboxBacklogCursor>,
        limit: u16,
    ) -> Result<Self, InspectionPageError> {
        if !(1..=Self::MAX_LIMIT).contains(&limit) {
            return Err(InspectionPageError);
        }
        Ok(Self { after, limit })
    }
    pub fn limit(&self) -> u16 {
        self.limit
    }
}

/// Global read-only backlog browsing, including live and exhausted claims.
/// The application authorizes this cross-job scope. Pages are separate snapshots
/// and do not reserve deliveries or grant publication authority.
pub trait OutboxBacklogInspectionRepository: Send + Sync {
    fn unpublished_deliveries<'a>(
        &'a self,
        page: &'a OutboxBacklogPage,
    ) -> InspectionFuture<'a, Vec<DeliverySummary>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backlog_pages_are_bounded_and_keep_both_cursor_fields() {
        assert!(OutboxBacklogPage::new(None, 0).is_err());
        assert!(OutboxBacklogPage::new(None, 101).is_err());
        let cursor = OutboxBacklogCursor {
            created_at: SystemTime::UNIX_EPOCH,
            delivery_id: DeliveryId::new("delivery").unwrap(),
        };
        let page = OutboxBacklogPage::new(Some(cursor.clone()), 100).unwrap();
        assert_eq!(page.limit(), 100);
        assert_eq!(page.after, Some(cursor));
    }
}

/// Maximum unpublished deliveries classified in one health observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxHealthLimit(u16);
impl OutboxHealthLimit {
    pub const MAX_LIMIT: u16 = 1000;
    pub fn new(limit: u16) -> Result<Self, OutboxHealthLimitError> {
        if !(1..=Self::MAX_LIMIT).contains(&limit) {
            return Err(OutboxHealthLimitError);
        }
        Ok(Self(limit))
    }
    pub fn get(self) -> u16 {
        self.0
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxHealthLimitError;
impl std::fmt::Display for OutboxHealthLimitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("outbox health sample limit must be between 1 and 1000")
    }
}
impl std::error::Error for OutboxHealthLimitError {}

/// Counts describe the oldest sampled prefix, never an estimated global total.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxBacklogHealth {
    pub observed_at: SystemTime,
    pub sampled_count: u16,
    /// True only when the entire unpublished backlog fit in this sample.
    pub complete: bool,
    pub oldest_created_at: Option<SystemTime>,
    pub ready_to_claim: u16,
    /// Reusable unclaimed deliveries whose creation time is still in the future.
    pub not_yet_eligible: u16,
    pub claimed: u16,
    pub generation_exhausted: u16,
}

/// Global application-authorized health reads. An incomplete sample with zero
/// ready deliveries does not prove the publisher has no claimable work.
pub trait OutboxHealthInspectionRepository: Send + Sync {
    fn backlog_health<'a>(
        &'a self,
        limit: OutboxHealthLimit,
    ) -> InspectionFuture<'a, OutboxBacklogHealth>;
}

#[cfg(test)]
mod health_tests {
    use super::*;
    #[test]
    fn health_budget_rejects_zero_and_unbounded_samples() {
        assert!(OutboxHealthLimit::new(0).is_err());
        assert!(OutboxHealthLimit::new(1001).is_err());
        assert_eq!(OutboxHealthLimit::new(1000).unwrap().get(), 1000);
    }
}
