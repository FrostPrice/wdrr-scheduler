//! Deterministic ring driver for the pure queue-local WDRR transitions.
//! It is a reference model, not a scheduler process or PostgreSQL substitute.

use wdrr_scheduler_core::{
    CreditDecision, CursorMove, JobCost, QueueReadiness, WdrConfig, WdrCredit, Weight,
};

struct Queue {
    name: &'static str,
    weight: Weight,
    cost: JobCost,
    blocked: bool,
    credit: WdrCredit,
}

impl Queue {
    fn new(name: &'static str, weight: u32, cost: u32) -> Self {
        Self {
            name,
            weight: Weight::new(weight).unwrap(),
            cost: JobCost::new(cost).unwrap(),
            blocked: false,
            credit: WdrCredit::default(),
        }
    }
}

struct Ring {
    config: WdrConfig,
    queues: Vec<Queue>,
    cursor: usize,
}

impl Ring {
    fn new(queues: Vec<Queue>, max_cost: u32) -> Self {
        assert!(!queues.is_empty());
        Self {
            config: WdrConfig::new(1, 3, max_cost, 12).unwrap(),
            queues,
            cursor: 0,
        }
    }

    /// Each call represents one bounded transaction's selection work.
    /// `None` means continue promptly, never proof that the partition is idle.
    fn step(&mut self, scan_budget: usize) -> Option<&'static str> {
        assert!(scan_budget > 0);
        for _ in 0..scan_budget {
            let queue = &mut self.queues[self.cursor];
            let readiness = if queue.blocked {
                QueueReadiness::Blocked
            } else {
                QueueReadiness::Ready(queue.cost)
            };
            let decision = queue
                .credit
                .visit(self.config, queue.weight, readiness)
                .unwrap();
            match decision {
                CreditDecision::Affordable => {
                    // This synthetic queue is continuously backlogged and its
                    // previous head completes before the next opportunity.
                    let movement = queue
                        .credit
                        .commit_claim(self.config, queue.cost, Some(queue.cost))
                        .unwrap();
                    let name = queue.name;
                    if movement == CursorMove::Advance {
                        self.cursor = (self.cursor + 1) % self.queues.len();
                    }
                    return Some(name);
                }
                CreditDecision::Empty | CreditDecision::Blocked | CreditDecision::NeedsCredit => {
                    queue.credit.advance();
                    self.cursor = (self.cursor + 1) % self.queues.len();
                }
            }
        }
        None
    }

    fn next_claim(&mut self, scan_budget: usize) -> &'static str {
        for _ in 0..100 {
            if let Some(name) = self.step(scan_budget) {
                return name;
            }
        }
        panic!("synthetic eligible ring did not make progress");
    }
}

#[test]
fn equal_cost_weights_produce_weighted_claim_order() {
    let mut ring = Ring::new(vec![Queue::new("a", 2, 1), Queue::new("b", 1, 1)], 1);
    let claims: Vec<_> = (0..12).map(|_| ring.next_claim(1)).collect();
    assert_eq!(
        claims,
        ["a", "a", "b", "a", "a", "b", "a", "a", "b", "a", "a", "b"]
    );
    assert!(ring.queues.iter().all(|queue| queue.credit.deficit() <= 12));
}

#[test]
fn over_cost_head_accumulates_only_on_eligible_visits() {
    let mut ring = Ring::new(
        vec![Queue::new("large", 1, 3), Queue::new("small", 1, 1)],
        3,
    );
    let claims: Vec<_> = (0..11).map(|_| ring.next_claim(1)).collect();
    assert_eq!(
        claims,
        [
            "small", "small", "large", "small", "small", "small", "large", "small", "small",
            "small", "large"
        ]
    );
    // Equal weights distribute cost units, not equal numbers of jobs.
    let large_work = claims.iter().filter(|name| **name == "large").count() * 3;
    let small_work = claims.iter().filter(|name| **name == "small").count();
    assert!(large_work.abs_diff(small_work) <= 1);
}

#[test]
fn blocked_user_does_not_hide_another_ready_user_at_scan_boundary() {
    let mut ring = Ring::new(
        vec![Queue::new("blocked", 3, 1), Queue::new("ready", 1, 1)],
        1,
    );
    ring.queues[0].blocked = true;
    assert_eq!(ring.step(1), None);
    assert_eq!(ring.cursor, 1);
    assert_eq!(ring.queues[0].credit.deficit(), 0);
    assert_eq!(ring.step(1), Some("ready"));
    assert_eq!(ring.cursor, 0);
    assert_eq!(ring.queues[0].credit.deficit(), 0);

    ring.queues[0].blocked = false;
    assert_eq!(ring.step(1), Some("blocked"));
}

#[test]
fn bounded_scan_resumes_past_multiple_blocked_queues() {
    let mut ring = Ring::new(
        vec![
            Queue::new("first", 1, 1),
            Queue::new("second", 1, 1),
            Queue::new("third", 1, 1),
        ],
        1,
    );
    ring.queues[0].blocked = true;
    ring.queues[1].blocked = true;
    assert_eq!(ring.step(1), None);
    assert_eq!(ring.cursor, 1);
    assert_eq!(ring.step(1), None);
    assert_eq!(ring.cursor, 2);
    assert_eq!(ring.step(1), Some("third"));
    assert_eq!(ring.cursor, 0);
}

#[test]
fn retained_cursor_skips_a_head_that_is_still_leased() {
    let mut ring = Ring::new(vec![Queue::new("a", 2, 1), Queue::new("b", 1, 1)], 1);
    assert_eq!(ring.step(1), Some("a"));
    assert_eq!(ring.cursor, 0);
    assert_eq!(ring.queues[0].credit.deficit(), 1);

    ring.queues[0].blocked = true;
    assert_eq!(ring.step(1), None);
    assert_eq!(ring.cursor, 1);
    assert_eq!(ring.queues[0].credit.deficit(), 1);
    assert_eq!(ring.step(1), Some("b"));
}

#[test]
fn prestart_refund_does_not_rewind_cursor_or_grant_a_visit() {
    let mut ring = Ring::new(vec![Queue::new("a", 1, 1), Queue::new("b", 1, 1)], 1);
    assert_eq!(ring.step(1), Some("a"));
    assert_eq!(ring.cursor, 1);
    assert_eq!(ring.queues[0].credit.deficit(), 0);
    assert_eq!(
        ring.queues[0]
            .credit
            .refund_unstarted(ring.config, JobCost::new(1).unwrap()),
        Ok(0)
    );
    assert_eq!(ring.cursor, 1);
    assert_eq!(ring.queues[0].credit.deficit(), 1);
    assert!(!ring.queues[0].credit.funded_visit());
    assert_eq!(ring.step(1), Some("b"));
}

#[test]
fn bounded_credit_and_progress_hold_for_small_weight_cost_matrix() {
    for first_weight in 1..=3 {
        for second_weight in 1..=3 {
            for first_cost in 1..=4 {
                for second_cost in 1..=4 {
                    let mut ring = Ring::new(
                        vec![
                            Queue::new("first", first_weight, first_cost),
                            Queue::new("second", second_weight, second_cost),
                        ],
                        4,
                    );
                    let mut counts = [0_u32; 2];
                    for _ in 0..100 {
                        let name = ring.next_claim(1);
                        counts[usize::from(name == "second")] += 1;
                        assert!(ring.queues.iter().all(|queue| queue.credit.deficit() <= 12));
                    }
                    assert!(counts[0] > 0, "first queue starved");
                    assert!(counts[1] > 0, "second queue starved");
                }
            }
        }
    }
}
