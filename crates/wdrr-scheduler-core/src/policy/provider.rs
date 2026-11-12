use std::num::NonZeroU32;
use std::time::Duration;

use super::rate::StartInterval;
use crate::ConfigError;

/// Structural limits for one provider partition, without deployment defaults.
///
/// A start interval spaces attempt-start authorizations. `max_in_flight`
/// bounds concurrent leased reservations, including work not yet started.
/// Neither value performs scheduling or reserves capacity by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderLimits {
    start_interval: StartInterval,
    max_in_flight: NonZeroU32,
}

impl ProviderLimits {
    /// Rounds a positive interval up to whole microseconds, never down.
    ///
    /// A future PostgreSQL implementation must persist and enforce these
    /// normalized values; it must not derive a shorter interval from the
    /// original `Duration`.
    pub fn new(start_interval: Duration, max_in_flight: u32) -> Result<Self, ConfigError> {
        let start_interval = StartInterval::new(start_interval, "provider start interval")?;
        let max_in_flight =
            NonZeroU32::new(max_in_flight).ok_or(ConfigError::Zero("provider max in flight"))?;

        Ok(Self {
            start_interval,
            max_in_flight,
        })
    }

    pub fn start_interval(self) -> Duration {
        self.start_interval.as_duration()
    }

    pub fn max_in_flight(self) -> u32 {
        self.max_in_flight.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_independent() {
        let first = ProviderLimits::new(Duration::from_millis(5), 2).unwrap();
        let second = ProviderLimits::new(Duration::from_millis(5), 8).unwrap();
        let third = ProviderLimits::new(Duration::from_millis(10), 2).unwrap();
        assert_eq!(first.start_interval(), second.start_interval());
        assert_ne!(first.max_in_flight(), second.max_in_flight());
        assert_ne!(first.start_interval(), third.start_interval());
        assert_eq!(first.max_in_flight(), third.max_in_flight());
    }

    #[test]
    fn rounds_interval_up_to_postgresql_precision() {
        assert_eq!(
            ProviderLimits::new(Duration::from_nanos(1), 1)
                .unwrap()
                .start_interval(),
            Duration::from_micros(1)
        );
        assert_eq!(
            ProviderLimits::new(Duration::from_nanos(1_001), 1)
                .unwrap()
                .start_interval(),
            Duration::from_micros(2)
        );
        assert_eq!(
            ProviderLimits::new(Duration::from_micros(3), 1)
                .unwrap()
                .start_interval(),
            Duration::from_micros(3)
        );
    }

    #[test]
    fn rejects_zero_and_unrepresentable_interval() {
        assert_eq!(
            ProviderLimits::new(Duration::ZERO, 1),
            Err(ConfigError::Zero("provider start interval"))
        );
        assert_eq!(
            ProviderLimits::new(Duration::from_micros(1), 0),
            Err(ConfigError::Zero("provider max in flight"))
        );
        assert_eq!(
            ProviderLimits::new(Duration::MAX, 1),
            Err(ConfigError::ExceedsDatabaseInteger(
                "provider start interval"
            ))
        );
        assert_eq!(
            ProviderLimits::new(
                Duration::from_micros(i64::MAX as u64) + Duration::from_nanos(1),
                1
            ),
            Err(ConfigError::ExceedsDatabaseInteger(
                "provider start interval"
            ))
        );
        assert_eq!(
            ProviderLimits::new(Duration::from_micros(i64::MAX as u64), 1)
                .unwrap()
                .start_interval(),
            Duration::from_micros(i64::MAX as u64)
        );
    }
}

/// Provider start spacing independent of concurrency, without defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderRateLimit(StartInterval);
impl ProviderRateLimit {
    pub fn new(interval: Duration) -> Result<Self, ConfigError> {
        Ok(Self(StartInterval::new(
            interval,
            "provider start interval",
        )?))
    }
    pub fn start_interval(self) -> Duration {
        self.0.as_duration()
    }
}
