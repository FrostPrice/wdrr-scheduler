use std::error::Error;
use std::fmt::{self, Display};
use std::time::Duration;

/// Structural execution budget for one application handler invocation.
///
/// The worker enforces the handler timeout and uses PostgreSQL server
/// time for lease deadlines. This value does not create or renew a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionTiming {
    handler_timeout: Duration,
    lease_duration: Duration,
    max_lease_lifetime: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionTimingError {
    Zero(&'static str),
    HandlerTimeoutNotBelowLease,
    LeaseExceedsMaximumLifetime,
}

impl Display for ExecutionTimingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero(field) => write!(f, "{field} must be positive"),
            Self::HandlerTimeoutNotBelowLease => {
                f.write_str("handler timeout must be shorter than lease duration")
            }
            Self::LeaseExceedsMaximumLifetime => {
                f.write_str("lease duration exceeds maximum lease lifetime")
            }
        }
    }
}

impl Error for ExecutionTimingError {}

impl ExecutionTiming {
    pub fn new(
        handler_timeout: Duration,
        lease_duration: Duration,
        max_lease_lifetime: Duration,
    ) -> Result<Self, ExecutionTimingError> {
        for (field, value) in [
            ("handler timeout", handler_timeout),
            ("lease duration", lease_duration),
            ("maximum lease lifetime", max_lease_lifetime),
        ] {
            if value.is_zero() {
                return Err(ExecutionTimingError::Zero(field));
            }
        }
        if handler_timeout >= lease_duration {
            return Err(ExecutionTimingError::HandlerTimeoutNotBelowLease);
        }
        if lease_duration > max_lease_lifetime {
            return Err(ExecutionTimingError::LeaseExceedsMaximumLifetime);
        }
        Ok(Self {
            handler_timeout,
            lease_duration,
            max_lease_lifetime,
        })
    }

    /// Outer budget for the application handler future, not its HTTP/SDK timeout.
    /// Applications configure and interpret provider request timeouts themselves.
    pub fn handler_timeout(self) -> Duration {
        self.handler_timeout
    }

    pub fn lease_duration(self) -> Duration {
        self.lease_duration
    }

    pub fn max_lease_lifetime(self) -> Duration {
        self.max_lease_lifetime
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_strict_handler_budget_and_equal_initial_maximum_lifetime() {
        let timing = ExecutionTiming::new(
            Duration::from_millis(999),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(timing.handler_timeout(), Duration::from_millis(999));
        assert_eq!(timing.lease_duration(), Duration::from_secs(1));
        assert_eq!(timing.max_lease_lifetime(), Duration::from_secs(1));
    }

    #[test]
    fn rejects_zero_and_unsafe_ordering() {
        let second = Duration::from_secs(1);
        let two_seconds = Duration::from_secs(2);
        assert_eq!(
            ExecutionTiming::new(Duration::ZERO, second, two_seconds),
            Err(ExecutionTimingError::Zero("handler timeout"))
        );
        assert_eq!(
            ExecutionTiming::new(second, Duration::ZERO, two_seconds),
            Err(ExecutionTimingError::Zero("lease duration"))
        );
        assert_eq!(
            ExecutionTiming::new(second, two_seconds, Duration::ZERO),
            Err(ExecutionTimingError::Zero("maximum lease lifetime"))
        );
        assert_eq!(
            ExecutionTiming::new(second, second, two_seconds),
            Err(ExecutionTimingError::HandlerTimeoutNotBelowLease)
        );
        assert_eq!(
            ExecutionTiming::new(two_seconds, second, two_seconds),
            Err(ExecutionTimingError::HandlerTimeoutNotBelowLease)
        );
        assert_eq!(
            ExecutionTiming::new(Duration::from_millis(1), two_seconds, second),
            Err(ExecutionTimingError::LeaseExceedsMaximumLifetime)
        );
    }
}
