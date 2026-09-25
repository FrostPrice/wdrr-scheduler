use std::num::NonZeroU64;
use std::time::Duration;

use crate::ConfigError;

/// Shared, conservatively rounded representation for smooth start intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartInterval(NonZeroU64);

impl StartInterval {
    pub(crate) fn new(duration: Duration, field: &'static str) -> Result<Self, ConfigError> {
        if duration.is_zero() {
            return Err(ConfigError::Zero(field));
        }

        let micros =
            duration.as_micros() + u128::from(!duration.subsec_nanos().is_multiple_of(1_000));
        if micros > i64::MAX as u128 {
            return Err(ConfigError::ExceedsDatabaseInteger(field));
        }

        Ok(Self(NonZeroU64::new(micros as u64).expect(
            "positive duration rounds to at least one microsecond",
        )))
    }

    pub(crate) fn as_duration(self) -> Duration {
        Duration::from_micros(self.0.get())
    }
}

/// Structural start-rate ceiling for one effective user at the configured scope.
///
/// The scope determines the durable rate key; this value only specifies the
/// minimum interval between authorized starts. It does not enforce that
/// interval or select a WDRR queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserRateLimit {
    start_interval: StartInterval,
}

impl UserRateLimit {
    /// Rounds a positive interval up to whole microseconds, never down.
    pub fn new(start_interval: Duration) -> Result<Self, ConfigError> {
        Ok(Self {
            start_interval: StartInterval::new(start_interval, "user start interval")?,
        })
    }

    pub fn start_interval(self) -> Duration {
        self.start_interval.as_duration()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_interval_uses_the_provider_normalization_rule() {
        assert_eq!(
            UserRateLimit::new(Duration::from_nanos(1_001))
                .unwrap()
                .start_interval(),
            Duration::from_micros(2)
        );
        assert_eq!(
            UserRateLimit::new(Duration::from_micros(i64::MAX as u64))
                .unwrap()
                .start_interval(),
            Duration::from_micros(i64::MAX as u64)
        );
    }

    #[test]
    fn user_interval_rejects_zero_and_database_overflow() {
        assert_eq!(
            UserRateLimit::new(Duration::ZERO),
            Err(ConfigError::Zero("user start interval"))
        );
        assert_eq!(
            UserRateLimit::new(Duration::from_micros(i64::MAX as u64) + Duration::from_nanos(1)),
            Err(ConfigError::ExceedsDatabaseInteger("user start interval"))
        );
    }
}
