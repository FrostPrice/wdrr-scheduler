use crate::{InspectionFuture, PartitionKey, QueueDispatchBlock};
use std::{error::Error, fmt, time::SystemTime};

/// Maximum queues classified in one statement; one extra detects incompleteness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EligibilityLimit(u16);
impl EligibilityLimit {
    pub const MAX: u16 = 1000;
    pub fn new(value: u16) -> Result<Self, EligibilityLimitError> {
        if value == 0 || value > Self::MAX {
            Err(EligibilityLimitError)
        } else {
            Ok(Self(value))
        }
    }
    pub fn get(self) -> u16 {
        self.0
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EligibilityLimitError;
impl fmt::Display for EligibilityLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("eligibility limit must be between 1 and 1000")
    }
}
impl Error for EligibilityLimitError {}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EligibilityBlockCount {
    pub blocker: QueueDispatchBlock,
    /// A queue may contribute to several blocker counts.
    pub count: u16,
}
/// Bounded ring-prefix observation. No execution, reconciliation, or drain authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionEligibility {
    pub observed_at: SystemTime,
    pub sampled_count: u16,
    pub complete: bool,
    /// No observed diagnostic blockers; not a claim or attempt authorization.
    pub eligible_count: u16,
    pub blockers: Vec<EligibilityBlockCount>,
    /// Minimum persisted readiness among sampled eligible heads. Not continuous
    /// eligibility age; incomplete samples do not establish a partition minimum.
    pub oldest_eligible_ready_at: Option<SystemTime>,
}
pub trait PartitionEligibilityInspectionRepository: Send + Sync {
    fn partition_eligibility<'a>(
        &'a self,
        partition: &'a PartitionKey,
        limit: EligibilityLimit,
    ) -> InspectionFuture<'a, Option<PartitionEligibility>>;
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn limits_bound_queue_work() {
        assert!(EligibilityLimit::new(0).is_err());
        assert_eq!(EligibilityLimit::new(1).unwrap().get(), 1);
        assert_eq!(EligibilityLimit::new(1000).unwrap().get(), 1000);
        assert!(EligibilityLimit::new(1001).is_err());
    }
}
