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
