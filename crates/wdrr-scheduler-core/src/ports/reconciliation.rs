use std::{error::Error, fmt, future::Future, pin::Pin};

use crate::{EffectiveUserId, PartitionKey};

/// Budget for an exact count; the adapter may read one extra row to detect
/// whether the queue exceeds this budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconciliationLimit(u16);

impl ReconciliationLimit {
    pub const MAX: u16 = 1_000;

    pub fn new(value: u16) -> Result<Self, ReconciliationLimitError> {
        if value == 0 || value > Self::MAX {
            return Err(ReconciliationLimitError);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u16 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconciliationLimitError;

impl fmt::Display for ReconciliationLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "reconciliation limit must be between 1 and {}",
            ReconciliationLimit::MAX
        )
    }
}
impl Error for ReconciliationLimitError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueReconciliation {
    pub stored_pending: u64,
    pub stored_head_sequence: Option<u64>,
    /// Number of active rows actually examined. Equals the exact count only
    /// when `complete` is true.
    pub observed_pending: u16,
    pub observed_head_sequence: Option<u64>,
    pub complete: bool,
}

impl QueueReconciliation {
    pub fn head_matches(&self) -> bool {
        self.stored_head_sequence == self.observed_head_sequence
    }

    /// `None` means the job budget was exhausted, so the exact count is unknown.
    pub fn pending_matches(&self) -> Option<bool> {
        self.complete
            .then(|| self.stored_pending == u64::from(self.observed_pending))
    }

    pub fn is_consistent(&self) -> bool {
        self.head_matches() && self.pending_matches() == Some(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconciliationError {
    Unavailable,
    InconsistentState,
}

impl fmt::Display for ReconciliationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("scheduler reconciliation unavailable"),
            Self::InconsistentState => f.write_str("scheduler state is inconsistent"),
        }
    }
}
impl Error for ReconciliationError {}

pub type ReconciliationFuture<'a> = Pin<
    Box<dyn Future<Output = Result<Option<QueueReconciliation>, ReconciliationError>> + Send + 'a>,
>;

/// Read-only, one-queue check against a bounded sample of authoritative jobs.
/// A concurrent write may change a later check; this does not authorize repair.
pub trait ReconciliationRepository: Send + Sync {
    fn check_queue<'a>(
        &'a self,
        partition: &'a PartitionKey,
        user: &'a EffectiveUserId,
        limit: ReconciliationLimit,
    ) -> ReconciliationFuture<'a>;
}

/// Counts in one partition, observed from at most `limit + 1` active jobs.
/// An incomplete sample cannot verify any stored counter exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionReconciliation {
    pub stored_pending: u64,
    pub stored_in_flight: u64,
    pub stored_unstarted: u64,
    pub observed_pending: u16,
    pub observed_in_flight: u16,
    pub observed_unstarted: u16,
    pub complete: bool,
}

impl PartitionReconciliation {
    pub fn pending_matches(&self) -> Option<bool> {
        self.complete
            .then(|| self.stored_pending == u64::from(self.observed_pending))
    }

    pub fn in_flight_matches(&self) -> Option<bool> {
        self.complete
            .then(|| self.stored_in_flight == u64::from(self.observed_in_flight))
    }

    pub fn unstarted_matches(&self) -> Option<bool> {
        self.complete
            .then(|| self.stored_unstarted == u64::from(self.observed_unstarted))
    }

    pub fn is_consistent(&self) -> bool {
        self.pending_matches() == Some(true)
            && self.in_flight_matches() == Some(true)
            && self.unstarted_matches() == Some(true)
    }
}

pub type PartitionReconciliationFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<Option<PartitionReconciliation>, ReconciliationError>>
            + Send
            + 'a,
    >,
>;

/// Read-only check of one partition's pending and lease counters. A later
/// write may change the snapshot; this report does not authorize repair.
pub trait PartitionReconciliationRepository: Send + Sync {
    fn check_partition<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: ReconciliationLimit,
    ) -> PartitionReconciliationFuture<'a>;
}

/// Global pending capacity compared with a bounded sample across partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalCapacityReconciliation {
    pub stored_pending: u64,
    pub observed_pending: u16,
    pub complete: bool,
}

impl GlobalCapacityReconciliation {
    pub fn pending_matches(&self) -> Option<bool> {
        self.complete
            .then(|| self.stored_pending == u64::from(self.observed_pending))
    }

    pub fn is_consistent(&self) -> bool {
        self.pending_matches() == Some(true)
    }
}

pub type GlobalCapacityReconciliationFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<Option<GlobalCapacityReconciliation>, ReconciliationError>>
            + Send
            + 'a,
    >,
>;

/// Read-only singleton check. An incomplete sample cannot verify the counter;
/// a complete snapshot may become stale after the check returns.
pub trait GlobalCapacityReconciliationRepository: Send + Sync {
    fn check_global_capacity(
        &self,
        limit: ReconciliationLimit,
    ) -> GlobalCapacityReconciliationFuture<'_>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_and_incomplete_counts_are_explicit() {
        assert!(ReconciliationLimit::new(0).is_err());
        assert!(ReconciliationLimit::new(1_001).is_err());
        assert_eq!(ReconciliationLimit::new(1_000).unwrap().get(), 1_000);
        let report = QueueReconciliation {
            stored_pending: 2,
            stored_head_sequence: Some(1),
            observed_pending: 2,
            observed_head_sequence: Some(1),
            complete: false,
        };
        assert_eq!(report.pending_matches(), None);
        assert!(!report.is_consistent());
    }
}
