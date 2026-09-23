use std::error::Error;
use std::fmt::{self, Display};
use std::time::Duration;

/// Structural timing bounds for one external provider attempt.
///
/// A future worker must enforce the request timeout and use PostgreSQL server
/// time for lease deadlines. This value does not create or renew a lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionTiming {
    request_timeout: Duration,
    lease_duration: Duration,
    max_lease_lifetime: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionTimingError {
    Zero(&'static str),
    RequestTimeoutNotBelowLease,
    LeaseExceedsMaximumLifetime,
}

impl Display for ExecutionTimingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero(field) => write!(f, "{field} must be positive"),
            Self::RequestTimeoutNotBelowLease => {
                f.write_str("request timeout must be shorter than lease duration")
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
        request_timeout: Duration,
        lease_duration: Duration,
        max_lease_lifetime: Duration,
    ) -> Result<Self, ExecutionTimingError> {
        for (field, value) in [
            ("request timeout", request_timeout),
            ("lease duration", lease_duration),
            ("maximum lease lifetime", max_lease_lifetime),
        ] {
            if value.is_zero() {
                return Err(ExecutionTimingError::Zero(field));
            }
        }
        if request_timeout >= lease_duration {
            return Err(ExecutionTimingError::RequestTimeoutNotBelowLease);
        }
        if lease_duration > max_lease_lifetime {
            return Err(ExecutionTimingError::LeaseExceedsMaximumLifetime);
        }
        Ok(Self {
            request_timeout,
            lease_duration,
            max_lease_lifetime,
        })
    }

    pub fn request_timeout(self) -> Duration {
        self.request_timeout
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
    fn accepts_strict_request_budget_and_equal_initial_maximum_lifetime() {
        let timing = ExecutionTiming::new(
            Duration::from_millis(999),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(timing.request_timeout(), Duration::from_millis(999));
        assert_eq!(timing.lease_duration(), Duration::from_secs(1));
        assert_eq!(timing.max_lease_lifetime(), Duration::from_secs(1));
    }

    #[test]
    fn rejects_zero_and_unsafe_ordering() {
        let second = Duration::from_secs(1);
        let two_seconds = Duration::from_secs(2);
        assert_eq!(
            ExecutionTiming::new(Duration::ZERO, second, two_seconds),
            Err(ExecutionTimingError::Zero("request timeout"))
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
            Err(ExecutionTimingError::RequestTimeoutNotBelowLease)
        );
        assert_eq!(
            ExecutionTiming::new(two_seconds, second, two_seconds),
            Err(ExecutionTimingError::RequestTimeoutNotBelowLease)
        );
        assert_eq!(
            ExecutionTiming::new(Duration::from_millis(1), two_seconds, second),
            Err(ExecutionTimingError::LeaseExceedsMaximumLifetime)
        );
    }
}
