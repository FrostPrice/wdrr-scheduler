use std::error::Error;
use std::fmt::{self, Display};
use std::num::NonZeroU32;
use std::time::Duration;

use crate::{ExecutionTiming, ProviderLimits};

/// Structural bounds for a claimed job before its external attempt starts.
///
/// These values alone neither reserve a permit nor enforce a deadline.
/// PostgreSQL claims apply their timing bounds and use the smaller of this
/// caller cap and the authoritative partition cap for unstarted reservations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandoffLimits {
    max_unstarted: NonZeroU32,
    handoff_timeout: Duration,
    safety_margin: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffLimitsError {
    Zero(&'static str),
    ExceedsDatabaseInteger(&'static str),
    AboveProviderCapacity {
        max_unstarted: u32,
        max_in_flight: u32,
    },
    InsufficientLeaseBudget,
}

impl Display for HandoffLimitsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero(field) => write!(f, "{field} must be positive"),
            Self::ExceedsDatabaseInteger(field) => {
                write!(f, "{field} exceeds the database integer range")
            }
            Self::AboveProviderCapacity {
                max_unstarted,
                max_in_flight,
            } => write!(
                f,
                "maximum unstarted claims {max_unstarted} exceeds provider capacity {max_in_flight}"
            ),
            Self::InsufficientLeaseBudget => f.write_str(
                "initial lease cannot cover handoff, handler execution, and safety margin",
            ),
        }
    }
}

impl Error for HandoffLimitsError {}

impl HandoffLimits {
    /// Validates capacity and timing without selecting operational defaults.
    ///
    /// Handoff and margin values are rounded *up* to PostgreSQL's microsecond
    /// precision before their sum is compared with the initial lease.
    pub fn new(
        max_unstarted: u32,
        handoff_timeout: Duration,
        safety_margin: Duration,
        provider: ProviderLimits,
        timing: ExecutionTiming,
    ) -> Result<Self, HandoffLimitsError> {
        let max_unstarted = NonZeroU32::new(max_unstarted)
            .ok_or(HandoffLimitsError::Zero("maximum unstarted claims"))?;
        if max_unstarted.get() > provider.max_in_flight() {
            return Err(HandoffLimitsError::AboveProviderCapacity {
                max_unstarted: max_unstarted.get(),
                max_in_flight: provider.max_in_flight(),
            });
        }

        let handoff_timeout = normalize_duration(handoff_timeout, "handoff timeout")?;
        let safety_margin = normalize_duration(safety_margin, "handoff safety margin")?;
        let limits = Self {
            max_unstarted,
            handoff_timeout,
            safety_margin,
        };
        ClaimTiming::new(timing, limits)?;
        Ok(limits)
    }

    pub fn max_unstarted(self) -> u32 {
        self.max_unstarted.get()
    }

    pub fn handoff_timeout(self) -> Duration {
        self.handoff_timeout
    }

    pub fn safety_margin(self) -> Duration {
        self.safety_margin
    }
}

/// A validated dispatch budget shared by ring preparation and claim.
/// Requirements round up to whole microseconds and lease budgets round down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimTiming {
    lease_us: i64,
    max_lease_us: i64,
    handoff_us: i64,
    start_budget_us: i64,
    required_us: i64,
    max_unstarted: i32,
}

impl ClaimTiming {
    /// Validate the actual pairing even when the handoff was constructed
    /// for a different execution policy.
    pub fn new(
        timing: ExecutionTiming,
        handoff: HandoffLimits,
    ) -> Result<Self, HandoffLimitsError> {
        use HandoffLimitsError::{ExceedsDatabaseInteger, InsufficientLeaseBudget};

        let handler = timing.handler_timeout();
        let handler_us =
            handler.as_micros() + u128::from(!handler.subsec_nanos().is_multiple_of(1_000));
        // Each input is a Duration, so the sum in u128 microseconds cannot overflow.
        let start_budget_us = handler_us + handoff.safety_margin.as_micros();
        let handoff_us = handoff.handoff_timeout.as_micros();
        let required_us = start_budget_us + handoff_us;
        let lease_us = timing.lease_duration().as_micros();
        if required_us > lease_us {
            return Err(InsufficientLeaseBudget);
        }
        let lease_us =
            i64::try_from(lease_us).map_err(|_| ExceedsDatabaseInteger("lease duration"))?;
        let max_lease_us = i64::try_from(timing.max_lease_lifetime().as_micros())
            .map_err(|_| ExceedsDatabaseInteger("maximum lease lifetime"))?;
        let max_unstarted = i32::try_from(handoff.max_unstarted())
            .map_err(|_| ExceedsDatabaseInteger("maximum unstarted claims"))?;
        // The three required intervals are positive and bounded by lease_us.
        Ok(Self {
            lease_us,
            max_lease_us,
            handoff_us: handoff_us as i64,
            start_budget_us: start_budget_us as i64,
            required_us: required_us as i64,
            max_unstarted,
        })
    }

    pub fn lease_us(self) -> i64 {
        self.lease_us
    }
    pub fn max_lease_us(self) -> i64 {
        self.max_lease_us
    }
    pub fn handoff_us(self) -> i64 {
        self.handoff_us
    }
    /// Handler timeout and the post-handoff safety margin.
    pub fn start_budget_us(self) -> i64 {
        self.start_budget_us
    }
    /// The full claim window including handoff.
    pub fn required_us(self) -> i64 {
        self.required_us
    }
    pub fn max_unstarted(self) -> i32 {
        self.max_unstarted
    }
}

fn normalize_duration(
    duration: Duration,
    field: &'static str,
) -> Result<Duration, HandoffLimitsError> {
    if duration.is_zero() {
        return Err(HandoffLimitsError::Zero(field));
    }

    let micros = duration.as_micros() + u128::from(!duration.subsec_nanos().is_multiple_of(1_000));
    if micros > i64::MAX as u128 {
        return Err(HandoffLimitsError::ExceedsDatabaseInteger(field));
    }
    Ok(Duration::from_micros(micros as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider(capacity: u32) -> ProviderLimits {
        ProviderLimits::new(Duration::from_millis(1), capacity).unwrap()
    }

    fn timing() -> ExecutionTiming {
        ExecutionTiming::new(
            Duration::from_millis(5),
            Duration::from_millis(10),
            Duration::from_millis(20),
        )
        .unwrap()
    }

    #[test]
    fn accepts_capacity_boundary_and_exact_lease_budget() {
        let limits = HandoffLimits::new(
            2,
            Duration::from_millis(4),
            Duration::from_millis(1),
            provider(2),
            timing(),
        )
        .unwrap();
        assert_eq!(limits.max_unstarted(), 2);
        assert_eq!(limits.handoff_timeout(), Duration::from_millis(4));
        assert_eq!(limits.safety_margin(), Duration::from_millis(1));
    }

    #[test]
    fn rejects_zero_and_over_capacity() {
        assert_eq!(
            HandoffLimits::new(
                0,
                Duration::from_millis(1),
                Duration::from_millis(1),
                provider(2),
                timing()
            ),
            Err(HandoffLimitsError::Zero("maximum unstarted claims"))
        );
        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::ZERO,
                Duration::from_millis(1),
                provider(2),
                timing()
            ),
            Err(HandoffLimitsError::Zero("handoff timeout"))
        );
        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::from_millis(1),
                Duration::ZERO,
                provider(2),
                timing()
            ),
            Err(HandoffLimitsError::Zero("handoff safety margin"))
        );
        assert_eq!(
            HandoffLimits::new(
                3,
                Duration::from_millis(1),
                Duration::from_millis(1),
                provider(2),
                timing()
            ),
            Err(HandoffLimitsError::AboveProviderCapacity {
                max_unstarted: 3,
                max_in_flight: 2,
            })
        );
    }

    #[test]
    fn rounds_up_before_checking_budget() {
        let limits = HandoffLimits::new(
            1,
            Duration::from_nanos(1_001),
            Duration::from_nanos(1),
            provider(1),
            timing(),
        )
        .unwrap();
        assert_eq!(limits.handoff_timeout(), Duration::from_micros(2));
        assert_eq!(limits.safety_margin(), Duration::from_micros(1));

        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::from_millis(4) + Duration::from_nanos(1),
                Duration::from_millis(1),
                provider(1),
                timing(),
            ),
            Err(HandoffLimitsError::InsufficientLeaseBudget)
        );

        let fractional_lease = ExecutionTiming::new(
            Duration::from_micros(1) + Duration::from_nanos(1),
            Duration::from_micros(3) + Duration::from_nanos(500),
            Duration::from_micros(4),
        )
        .unwrap();
        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::from_micros(1),
                Duration::from_micros(1),
                provider(1),
                fractional_lease,
            ),
            Err(HandoffLimitsError::InsufficientLeaseBudget)
        );
    }

    #[test]
    fn rejects_unrepresentable_duration_and_overflowing_sum() {
        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::MAX,
                Duration::from_micros(1),
                provider(1),
                timing(),
            ),
            Err(HandoffLimitsError::ExceedsDatabaseInteger(
                "handoff timeout"
            ))
        );

        let huge_timing = ExecutionTiming::new(
            Duration::MAX - Duration::from_micros(1),
            Duration::MAX,
            Duration::MAX,
        )
        .unwrap();
        assert_eq!(
            HandoffLimits::new(
                1,
                Duration::from_micros(1),
                Duration::from_micros(1),
                provider(1),
                huge_timing,
            ),
            Err(HandoffLimitsError::InsufficientLeaseBudget)
        );
    }
}
