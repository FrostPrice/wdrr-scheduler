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
