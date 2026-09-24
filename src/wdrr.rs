use std::error::Error;
use std::fmt::{self, Display};

use crate::{ConfigError, JobCost, WdrConfig, Weight};

/// Queue-local WDRR credit and whether the current cursor visit was funded.
///
/// This is a pure value, not an in-memory source of scheduling authority.
/// A coordinator must load and persist it with the durable ring cursor in a
/// fenced PostgreSQL transaction before treating a decision as committed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WdrCredit {
    deficit: u64,
    funded_visit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueReadiness {
    Empty,
    Blocked,
    Ready(JobCost),
}

/// Outcome of inspecting one queue at the current ring cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreditDecision {
    Empty,
    Blocked,
    NeedsCredit,
    Affordable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorMove {
    Retain,
    Advance,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WdrDecisionError {
    Config(ConfigError),
    DeficitAboveMaximum { deficit: u64, maximum: u64 },
    NotAffordable,
}

impl Display for WdrDecisionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => Display::fmt(error, f),
            Self::DeficitAboveMaximum { deficit, maximum } => {
                write!(f, "deficit {deficit} exceeds configured maximum {maximum}")
            }
            Self::NotAffordable => f.write_str("head cost is not funded by the current visit"),
        }
    }
}

impl Error for WdrDecisionError {}

impl From<ConfigError> for WdrDecisionError {
    fn from(value: ConfigError) -> Self {
        Self::Config(value)
    }
}

impl WdrCredit {
    /// Restores persisted credit without silently truncating it after a policy
    /// change. A configuration update must explicitly cap and audit old credit.
    pub fn restore(
        deficit: u64,
        funded_visit: bool,
        config: WdrConfig,
    ) -> Result<Self, WdrDecisionError> {
        if deficit > config.max_deficit() {
            return Err(WdrDecisionError::DeficitAboveMaximum {
                deficit,
                maximum: config.max_deficit(),
            });
        }
        Ok(Self {
            deficit,
            funded_visit,
        })
    }

    pub fn deficit(self) -> u64 {
        self.deficit
    }

    pub fn funded_visit(self) -> bool {
        self.funded_visit
    }

    /// Inspects one FIFO head. Rate, lease, deadline, and mode checks belong
    /// to the authoritative caller before it labels the head `Ready`.
    ///
    /// Repeated inspection in the same visit does not grant another quantum.
    /// An unaffordable head must advance the cursor before another visit.
    pub fn visit(
        &mut self,
        config: WdrConfig,
        weight: Weight,
        head: QueueReadiness,
    ) -> Result<CreditDecision, WdrDecisionError> {
        self.check_bound(config)?;
        match head {
            QueueReadiness::Empty => {
                *self = Self::default();
                Ok(CreditDecision::Empty)
            }
            QueueReadiness::Blocked => Ok(CreditDecision::Blocked),
            QueueReadiness::Ready(cost) => {
                config.validate_cost(cost)?;
                let quantum = config.quantum_for(weight)?.get();
                if !self.funded_visit {
                    self.deficit = self
                        .deficit
                        .saturating_add(quantum)
                        .min(config.max_deficit());
                    self.funded_visit = true;
                }
                if self.deficit >= u64::from(cost.get()) {
                    Ok(CreditDecision::Affordable)
                } else {
                    Ok(CreditDecision::NeedsCredit)
                }
            }
        }
    }

    /// Debits an affordable, revalidated head only in a committed claim.
    ///
    /// `next_ready_cost` is provisional: provide it only when another queued
    /// FIFO head could be ready after this lease releases. A retained cursor
    /// must recheck the head at the next opportunity; a still-leased head is
    /// blocked and advances without new quantum.
    pub fn commit_claim(
        &mut self,
        config: WdrConfig,
        cost: JobCost,
        next_ready_cost: Option<JobCost>,
    ) -> Result<CursorMove, WdrDecisionError> {
        self.check_bound(config)?;
        config.validate_cost(cost)?;
        if let Some(next) = next_ready_cost {
            config.validate_cost(next)?;
        }
        if !self.funded_visit || self.deficit < u64::from(cost.get()) {
            return Err(WdrDecisionError::NotAffordable);
        }

        self.deficit -= u64::from(cost.get());
        if next_ready_cost.is_some_and(|next| self.deficit >= u64::from(next.get())) {
            Ok(CursorMove::Retain)
        } else {
            self.advance();
            Ok(CursorMove::Advance)
        }
    }

    /// Ends this visit when the ring cursor moves to another queue.
    /// Blocked queues retain bounded residual credit but earn no missed visits.
    pub fn advance(&mut self) {
        self.funded_visit = false;
    }

    /// Restores only the cost of a claim that never reached attempt start.
    ///
    /// Returns truncated credit for audit when the current cap is smaller.
    /// The durable caller must fence and apply this transition exactly once;
    /// this pure function cannot make a duplicate refund idempotent.
    pub fn refund_unstarted(
        &mut self,
        config: WdrConfig,
        cost: JobCost,
    ) -> Result<u64, WdrDecisionError> {
        self.check_bound(config)?;
        // A lowered admission maximum does not erase an older claim's debit.
        let credited = u64::from(cost.get()).min(config.max_deficit() - self.deficit);
        self.deficit += credited;
        Ok(u64::from(cost.get()) - credited)
    }

    fn check_bound(self, config: WdrConfig) -> Result<(), WdrDecisionError> {
        if self.deficit > config.max_deficit() {
            Err(WdrDecisionError::DeficitAboveMaximum {
                deficit: self.deficit,
                maximum: config.max_deficit(),
            })
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> WdrConfig {
        WdrConfig::new(1, 3, 4, 8).unwrap()
    }

    fn cost(value: u32) -> JobCost {
        JobCost::new(value).unwrap()
    }

    fn weight(value: u32) -> Weight {
        Weight::new(value).unwrap()
    }

    #[test]
    fn same_visit_never_adds_quantum_twice() {
        let mut credit = WdrCredit::default();
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Ready(cost(3))),
            Ok(CreditDecision::NeedsCredit)
        );
        assert_eq!(credit.deficit(), 2);
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Ready(cost(3))),
            Ok(CreditDecision::NeedsCredit)
        );
        assert_eq!(credit.deficit(), 2);
        credit.advance();
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Ready(cost(3))),
            Ok(CreditDecision::Affordable)
        );
        assert_eq!(credit.deficit(), 4);
    }

    #[test]
    fn quantum_is_capped_at_configured_maximum() {
        let mut credit = WdrCredit::restore(7, false, config()).unwrap();
        assert_eq!(
            credit.visit(config(), weight(3), QueueReadiness::Ready(cost(4))),
            Ok(CreditDecision::Affordable)
        );
        assert_eq!(credit.deficit(), 8);
    }

    #[test]
    fn blocked_queue_keeps_residual_without_credit_and_empty_resets() {
        let mut credit = WdrCredit::restore(3, false, config()).unwrap();
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Blocked),
            Ok(CreditDecision::Blocked)
        );
        credit.advance();
        assert_eq!(credit.deficit(), 3);
        assert!(!credit.funded_visit());
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Empty),
            Ok(CreditDecision::Empty)
        );
        assert_eq!(credit, WdrCredit::default());
    }

    #[test]
    fn claim_retains_cursor_only_with_spendable_next_head() {
        let mut credit = WdrCredit::default();
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Ready(cost(1))),
            Ok(CreditDecision::Affordable)
        );
        assert_eq!(
            credit.commit_claim(config(), cost(1), Some(cost(1))),
            Ok(CursorMove::Retain)
        );
        assert_eq!(credit.deficit(), 1);
        assert!(credit.funded_visit());
        assert_eq!(
            credit.visit(config(), weight(2), QueueReadiness::Ready(cost(1))),
            Ok(CreditDecision::Affordable)
        );
        assert_eq!(credit.deficit(), 1);
        assert_eq!(
            credit.commit_claim(config(), cost(1), Some(cost(1))),
            Ok(CursorMove::Advance)
        );
        assert_eq!(credit.deficit(), 0);
        assert!(!credit.funded_visit());
    }

    #[test]
    fn unfunded_or_over_cost_claim_is_rejected_without_mutation() {
        let mut credit = WdrCredit::default();
        assert_eq!(
            credit.commit_claim(config(), cost(1), None),
            Err(WdrDecisionError::NotAffordable)
        );
        assert_eq!(credit, WdrCredit::default());
        credit
            .visit(config(), weight(1), QueueReadiness::Ready(cost(2)))
            .unwrap();
        let before = credit;
        assert_eq!(
            credit.commit_claim(config(), cost(2), None),
            Err(WdrDecisionError::NotAffordable)
        );
        assert_eq!(credit, before);
    }

    #[test]
    fn refund_is_bounded_and_preserves_visit_phase() {
        let mut credit = WdrCredit::restore(7, true, config()).unwrap();
        assert_eq!(credit.refund_unstarted(config(), cost(3)), Ok(2));
        assert_eq!(credit.deficit(), 8);
        assert!(credit.funded_visit());

        let lowered_cost_policy = WdrConfig::new(1, 1, 1, 4).unwrap();
        let mut old_claim = WdrCredit::restore(2, false, lowered_cost_policy).unwrap();
        assert_eq!(
            old_claim.refund_unstarted(lowered_cost_policy, cost(3)),
            Ok(1)
        );
        assert_eq!(old_claim.deficit(), 4);

        assert_eq!(
            WdrCredit::restore(9, true, config()),
            Err(WdrDecisionError::DeficitAboveMaximum {
                deficit: 9,
                maximum: 8,
            })
        );
    }

    #[test]
    fn retained_visit_revalidates_current_weight_policy() {
        let mut credit = WdrCredit::restore(1, true, config()).unwrap();
        let lowered_weight_policy = WdrConfig::new(1, 1, 4, 8).unwrap();
        assert_eq!(
            credit.visit(
                lowered_weight_policy,
                weight(2),
                QueueReadiness::Ready(cost(1))
            ),
            Err(WdrDecisionError::Config(ConfigError::WeightAboveMaximum {
                weight: 2,
                maximum: 1,
            }))
        );
        assert_eq!(credit.deficit(), 1);
    }
}
