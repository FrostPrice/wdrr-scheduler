use std::error::Error;
use std::fmt::{self, Display};
use std::future::Future;
use std::pin::Pin;
use std::time::SystemTime;

use crate::{
    DisplayAlias, EffectiveUserId, JobCost, JobId, PartitionKey, SchedulerFence, UserRateScope,
    Weight,
};

/// A bounded, stable-key page of partitions. Continue after the last returned key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectionPage {
    pub after: Option<PartitionKey>,
    limit: u16,
    provider_match: Option<DisplayAlias>,
}

impl InspectionPage {
    pub const MAX_LIMIT: u16 = 100;

    pub fn new(after: Option<PartitionKey>, limit: u16) -> Result<Self, InspectionPageError> {
        if !(1..=Self::MAX_LIMIT).contains(&limit) {
            return Err(InspectionPageError);
        }
        Ok(Self {
            after,
            limit,
            provider_match: None,
        })
    }

    /// Filter by an exact provider ID or display alias.
    pub fn with_provider_match(mut self, value: DisplayAlias) -> Self {
        self.provider_match = Some(value);
        self
    }

    pub fn provider_match(&self) -> Option<&DisplayAlias> {
        self.provider_match.as_ref()
    }

    pub fn limit(&self) -> u16 {
        self.limit
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InspectionPageError;

impl Display for InspectionPageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "inspection page limit must be between 1 and {}",
            InspectionPage::MAX_LIMIT
        )
    }
}

impl Error for InspectionPageError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionMode {
    Active,
    Paused,
    Draining,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSummary {
    pub key: PartitionKey,
    pub display_alias: Option<DisplayAlias>,
    pub mode: PartitionMode,
    pub user_rate_scope: UserRateScope,
    pub pending_count: u64,
    pub max_pending: u64,
    pub max_user_pending: u64,
    pub in_flight: u32,
    pub max_in_flight: u32,
    pub unstarted: u32,
    pub max_unstarted: u32,
    /// `None` means no coordinator fence has ever been allocated.
    pub coordinator_fence: Option<SchedulerFence>,
    pub coordinator_expires_at: Option<SystemTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredJobState {
    Pending,
    Leased,
    RetryWait,
    Succeeded,
    Failed,
    Expired,
    Cancelled,
    Sidelined,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadJobSummary {
    pub id: JobId,
    pub sequence: u64,
    pub cost: JobCost,
    pub state: StoredJobState,
    pub ready_at: SystemTime,
    pub expires_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserQueueSummary {
    pub partition: PartitionKey,
    pub effective_user: EffectiveUserId,
    pub display_alias: Option<DisplayAlias>,
    pub ring_position: u64,
    pub weight: Weight,
    pub deficit: u64,
    pub visit_funded: bool,
    pub pending_count: u64,
    pub held: bool,
    pub head: Option<HeadJobSummary>,
}

/// Does not include storage errors, SQL, payloads, or user-supplied values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InspectionError {
    InvalidCursor,
    Unavailable,
    InconsistentState,
}

impl Display for InspectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCursor => f.write_str("inspection cursor timestamp is invalid"),
            Self::Unavailable => f.write_str("scheduler inspection unavailable"),
            Self::InconsistentState => f.write_str("scheduler state is inconsistent"),
        }
    }
}

impl Error for InspectionError {}

pub type InspectionFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, InspectionError>> + Send + 'a>>;

/// Read-only views of authoritative PostgreSQL state.
///
/// Pages use the partition key for continuation. A page shorter than its
/// requested limit has reached the end of the current database snapshot;
/// concurrent admissions or policy changes may alter later pages.
pub trait InspectionRepository: Send + Sync {
    fn partition<'a>(
        &'a self,
        key: &'a PartitionKey,
    ) -> InspectionFuture<'a, Option<PartitionSummary>>;
    fn partitions<'a>(
        &'a self,
        page: &'a InspectionPage,
    ) -> InspectionFuture<'a, Vec<PartitionSummary>>;
    fn user_queue<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
    ) -> InspectionFuture<'a, Option<UserQueueSummary>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_bound_prevents_unbounded_partition_scan() {
        assert!(InspectionPage::new(None, 0).is_err());
        assert!(InspectionPage::new(None, 101).is_err());
        assert_eq!(InspectionPage::new(None, 100).unwrap().limit(), 100);
    }
}
