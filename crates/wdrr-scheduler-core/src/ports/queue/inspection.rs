use crate::{DisplayAlias, InspectionFuture, PartitionKey, UserQueueSummary};
use std::{error::Error, fmt, time::SystemTime};

/// A keyset page of stored active queues. Ring order is not scheduling authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveQueuePage {
    after_ring_position: Option<u64>,
    limit: u16,
    user_match: Option<DisplayAlias>,
}
impl ActiveQueuePage {
    pub const MAX_LIMIT: u16 = 100;
    pub fn new(after_ring_position: Option<u64>, limit: u16) -> Result<Self, ActiveQueuePageError> {
        if !(1..=Self::MAX_LIMIT).contains(&limit) {
            return Err(ActiveQueuePageError::InvalidLimit);
        }
        if after_ring_position.is_some_and(|p| p == 0 || p > i64::MAX as u64) {
            return Err(ActiveQueuePageError::InvalidCursor);
        }
        Ok(Self {
            after_ring_position,
            limit,
            user_match: None,
        })
    }
    /// Filter active queues by an exact effective-user ID or display alias.
    pub fn with_user_match(mut self, value: DisplayAlias) -> Self {
        self.user_match = Some(value);
        self
    }

    pub fn user_match(&self) -> Option<&DisplayAlias> {
        self.user_match.as_ref()
    }

    pub fn after_ring_position(&self) -> Option<u64> {
        self.after_ring_position
    }
    pub fn limit(&self) -> u16 {
        self.limit
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveQueuePageError {
    InvalidLimit,
    InvalidCursor,
}
impl fmt::Display for ActiveQueuePageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLimit => "active queue page limit must be between 1 and 100",
            Self::InvalidCursor => "active queue cursor must be a positive PostgreSQL integer",
        })
    }
}
impl Error for ActiveQueuePageError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveQueueSnapshot {
    pub observed_at: SystemTime,
    pub queues: Vec<UserQueueSummary>,
    /// Last returned ring position if a lookahead queue exists; otherwise the
    /// end of this statement snapshot. Membership can change between calls.
    pub next_after_ring_position: Option<u64>,
}

/// Read-only pages of queues whose stored pending count is positive. Held,
/// retry-wait, and leased heads remain visible. No payloads or mutation tokens.
/// Missing partitions return None; existing empty partitions return an empty
/// page. A fresh pass is needed to observe newly active queues behind a cursor.
pub trait ActiveQueueInspectionRepository: Send + Sync {
    fn active_queues<'a>(
        &'a self,
        partition: &'a PartitionKey,
        page: &'a ActiveQueuePage,
    ) -> InspectionFuture<'a, Option<ActiveQueueSnapshot>>;
}
