use std::{fmt, num::NonZeroU32, time::Duration};

/// Explicit capped exponential equal-jitter ceilings for live retry delays.
/// This computes a delay; it does not authorize another attempt or classify
/// failures. Applications supply fresh jitter fractions and choose all limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryBackoff {
    initial_us: u64,
    maximum_us: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryBackoffError {
    InvalidBounds,
    ExceedsDatabaseInteger,
}

impl fmt::Display for RetryBackoffError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBounds => {
                f.write_str("retry ceilings must be positive and initial must not exceed maximum")
            }
            Self::ExceedsDatabaseInteger => {
                f.write_str("retry ceiling exceeds PostgreSQL BIGINT microseconds")
            }
        }
    }
}
impl std::error::Error for RetryBackoffError {}

impl RetryBackoff {
    /// Positive ceilings are rounded up to whole microseconds, never down.
    pub fn new(initial: Duration, maximum: Duration) -> Result<Self, RetryBackoffError> {
        if initial.is_zero() || maximum.is_zero() || initial > maximum {
            return Err(RetryBackoffError::InvalidBounds);
        }
        let micros = |value: Duration| {
            let rounded =
                value.as_micros() + u128::from(!value.subsec_nanos().is_multiple_of(1_000));
            if rounded > i64::MAX as u128 {
                Err(RetryBackoffError::ExceedsDatabaseInteger)
            } else {
                Ok(rounded as u64)
            }
        };
        Ok(Self {
            initial_us: micros(initial)?,
            maximum_us: micros(maximum)?,
        })
    }

    pub fn initial_ceiling(self) -> Duration {
        Duration::from_micros(self.initial_us)
    }
    pub fn maximum_ceiling(self) -> Duration {
        Duration::from_micros(self.maximum_us)
    }

    /// Delay after the one-based started attempt. Zero jitter selects the
    /// ceiling's rounded-up half; u64::MAX selects the full ceiling. Intermediate
    /// fractions use integer interpolation, not a random generator. This remains
    /// constant-time even for attempt numbers outside the durable attempt range.
    pub fn delay_after(self, attempt: NonZeroU32, jitter: u64) -> Duration {
        let exponent = (attempt.get() - 1).min(63);
        let ceiling = self
            .initial_us
            .saturating_mul(1_u64 << exponent)
            .min(self.maximum_us);
        let lower = ceiling.div_ceil(2);
        let offset = u128::from(ceiling - lower) * u128::from(jitter) / u128::from(u64::MAX);
        Duration::from_micros(lower + offset as u64)
    }
}
