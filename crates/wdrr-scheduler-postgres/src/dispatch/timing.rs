use wdrr_scheduler_core::{ExecutionTiming, HandoffLimits};

/// Claim writes and provisional reads must agree at PostgreSQL precision.
pub(super) struct ClaimTiming {
    pub lease_us: i64,
    pub max_lease_us: i64,
    pub handoff_us: i64,
    pub start_budget_us: i64,
    pub required_us: i64,
}

impl ClaimTiming {
    pub fn new(timing: ExecutionTiming, handoff: HandoffLimits) -> Option<Self> {
        // HandoffLimits already rounds its durations up to whole microseconds.
        let lease_us = i64::try_from(timing.lease_duration().as_micros()).ok()?;
        let max_lease_us = i64::try_from(timing.max_lease_lifetime().as_micros()).ok()?;
        let handoff_us = i64::try_from(handoff.handoff_timeout().as_micros()).ok()?;
        let handler = timing.handler_timeout();
        let handler_us =
            handler.as_micros() + u128::from(!handler.subsec_nanos().is_multiple_of(1_000));
        let start_budget_us =
            i64::try_from(handler_us + handoff.safety_margin().as_micros()).ok()?;
        let required_us = handoff_us.checked_add(start_budget_us)?;
        if required_us > lease_us || max_lease_us < lease_us {
            return None;
        }
        Some(Self {
            lease_us,
            max_lease_us,
            handoff_us,
            start_budget_us,
            required_us,
        })
    }
}
