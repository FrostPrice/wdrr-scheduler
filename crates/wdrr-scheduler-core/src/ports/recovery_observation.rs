/// Fixed low-cardinality recovery categories. No job, user, token, or error body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryCategory {
    Cancellation,
    LeasedExpiry,
    Handoff,
    UnleasedExpiry,
    Exhausted,
    InsufficientWindow,
    StartedRetry,
}
impl RecoveryCategory {
    pub const ALL: [Self; 7] = [
        Self::Cancellation,
        Self::LeasedExpiry,
        Self::Handoff,
        Self::UnleasedExpiry,
        Self::Exhausted,
        Self::InsufficientWindow,
        Self::StartedRetry,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cancellation => "cancellation",
            Self::LeasedExpiry => "leased_expiry",
            Self::Handoff => "handoff",
            Self::UnleasedExpiry => "unleased_expiry",
            Self::Exhausted => "exhausted",
            Self::InsufficientWindow => "insufficient_window",
            Self::StartedRetry => "started_retry",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryObservation {
    /// Only returned transitions are observed; failed/timed-out work may commit
    /// additional transitions not represented here.
    BatchCompleted {
        category: RecoveryCategory,
        transitions: usize,
    },
    BatchFailed {
        category: RecoveryCategory,
    },
    CycleTimedOut,
}
/// Local telemetry only. Implementations must be fast, nonblocking, and
/// nonpanicking. Observations never authorize execution or change recovery policy.
pub trait RecoveryObserver: Send + Sync {
    fn observe(&self, observation: RecoveryObservation);
}
