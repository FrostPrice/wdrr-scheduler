use std::sync::atomic::{AtomicU64, Ordering};
use wdrr_scheduler_core::{RecoveryCategory, RecoveryObservation, RecoveryObserver};

/// Process-local returned recovery results. Not exact durable transition totals.
#[derive(Default)]
pub struct RecoveryMetrics {
    batches: [AtomicU64; 7],
    failures: [AtomicU64; 7],
    transitions: [AtomicU64; 7],
    timeouts: AtomicU64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryBatchMetrics {
    pub category: RecoveryCategory,
    pub completed: u64,
    pub failed: u64,
    pub observed_transitions: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryMetricsSnapshot {
    pub batches: Vec<RecoveryBatchMetrics>,
    pub cycle_timeouts: u64,
}
fn index(category: RecoveryCategory) -> usize {
    match category {
        RecoveryCategory::Cancellation => 0,
        RecoveryCategory::LeasedExpiry => 1,
        RecoveryCategory::Handoff => 2,
        RecoveryCategory::UnleasedExpiry => 3,
        RecoveryCategory::Exhausted => 4,
        RecoveryCategory::InsufficientWindow => 5,
        RecoveryCategory::StartedRetry => 6,
    }
}
fn increment(counter: &AtomicU64, value: u64) {
    let mut old = counter.load(Ordering::Relaxed);
    loop {
        match counter.compare_exchange_weak(
            old,
            old.saturating_add(value),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(current) => old = current,
        }
    }
}
impl RecoveryObserver for RecoveryMetrics {
    fn observe(&self, event: RecoveryObservation) {
        match event {
            RecoveryObservation::BatchCompleted {
                category,
                transitions,
            } => {
                let i = index(category);
                increment(&self.batches[i], 1);
                increment(
                    &self.transitions[i],
                    u64::try_from(transitions).unwrap_or(u64::MAX),
                );
            }
            RecoveryObservation::BatchFailed { category } => {
                increment(&self.failures[index(category)], 1)
            }
            RecoveryObservation::CycleTimedOut => increment(&self.timeouts, 1),
        }
    }
}
impl RecoveryMetrics {
    /// Independent atomic observations; no cross-counter transaction or global sum.
    pub fn snapshot(&self) -> RecoveryMetricsSnapshot {
        RecoveryMetricsSnapshot {
            batches: RecoveryCategory::ALL
                .iter()
                .map(|&category| {
                    let i = index(category);
                    RecoveryBatchMetrics {
                        category,
                        completed: self.batches[i].load(Ordering::Relaxed),
                        failed: self.failures[i].load(Ordering::Relaxed),
                        observed_transitions: self.transitions[i].load(Ordering::Relaxed),
                    }
                })
                .collect(),
            cycle_timeouts: self.timeouts.load(Ordering::Relaxed),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counters_saturate_and_count_concurrent_local_observations() {
        let m = RecoveryMetrics::default();
        m.transitions[2].store(u64::MAX - 1, Ordering::Relaxed);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..100 {
                        m.observe(RecoveryObservation::BatchCompleted {
                            category: RecoveryCategory::Handoff,
                            transitions: 2,
                        });
                    }
                });
            }
        });
        m.observe(RecoveryObservation::BatchFailed {
            category: RecoveryCategory::Handoff,
        });
        m.observe(RecoveryObservation::CycleTimedOut);
        let s = m.snapshot();
        assert_eq!(s.batches[2].completed, 400);
        assert_eq!(s.batches[2].observed_transitions, u64::MAX);
        assert_eq!(s.batches[2].failed, 1);
        assert_eq!(s.cycle_timeouts, 1);
    }
}
