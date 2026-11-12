use crate::{
    DeliveryId, EventType, InspectionFuture, InspectionPage, InspectionPageError, JobId,
    TransitionVersion,
};
use std::{num::NonZeroU16, time::SystemTime};

/// Stable transition-version continuation for one job's delivery history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryInspectionPage {
    pub after: Option<TransitionVersion>,
    limit: u16,
}
impl DeliveryInspectionPage {
    pub const MAX_LIMIT: u16 = InspectionPage::MAX_LIMIT;
    pub fn new(after: Option<TransitionVersion>, limit: u16) -> Result<Self, InspectionPageError> {
        if !(1..=Self::MAX_LIMIT).contains(&limit) {
            return Err(InspectionPageError);
        }
        Ok(Self { after, limit })
    }
    pub fn limit(&self) -> u16 {
        self.limit
    }
}

/// Diagnostic classification at the database observation time, not authority
/// to publish or acknowledge an event. Published takes precedence over claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryPublicationState {
    Pending,
    Claimed,
    ClaimExpired,
    Published,
    /// No live claim remains and the publisher cannot allocate a new generation.
    GenerationExhausted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverySummary {
    pub id: DeliveryId,
    pub job_id: JobId,
    pub transition_version: TransitionVersion,
    pub event_type: EventType,
    pub payload_version: NonZeroU16,
    pub body_size: u64,
    pub created_at: SystemTime,
    pub published_at: Option<SystemTime>,
    pub claim_expires_at: Option<SystemTime>,
    pub observed_at: SystemTime,
    pub publication_state: DeliveryPublicationState,
}

/// Read-only, bounded metadata without event bodies or claim generations.
/// Empty results do not distinguish a missing job from a job without deliveries.
/// Pages are separate snapshots; continue after the last returned version.
pub trait JobDeliveryInspectionRepository: Send + Sync {
    fn job_deliveries<'a>(
        &'a self,
        job: &'a JobId,
        page: &'a DeliveryInspectionPage,
    ) -> InspectionFuture<'a, Vec<DeliverySummary>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delivery_pages_bound_work_and_preserve_the_transition_cursor() {
        assert!(DeliveryInspectionPage::new(None, 0).is_err());
        assert!(DeliveryInspectionPage::new(None, 101).is_err());
        let after = TransitionVersion::new(7).unwrap();
        let page = DeliveryInspectionPage::new(Some(after), 100).unwrap();
        assert_eq!(page.limit(), 100);
        assert_eq!(page.after, Some(after));
    }
}
