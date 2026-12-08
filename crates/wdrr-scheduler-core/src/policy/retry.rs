use std::error::Error;
use std::fmt::{self, Display};
use std::num::NonZeroU32;

/// A durable attempt budget, independent of the optional `RetryBackoff` delay policy.
///
/// The first attempt counts toward `max_attempts`. This type does not classify
/// failures, compute a retry time, or override a job's business deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    max_attempts: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPolicyError {
    ZeroAttempts,
    ExceedsDatabaseInteger,
}

impl Display for RetryPolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroAttempts => f.write_str("maximum attempts must be positive"),
            Self::ExceedsDatabaseInteger => {
                f.write_str("maximum attempts exceeds a PostgreSQL INTEGER")
            }
        }
    }
}

impl Error for RetryPolicyError {}

impl RetryPolicy {
    pub fn new(max_attempts: u32) -> Result<Self, RetryPolicyError> {
        let max_attempts = NonZeroU32::new(max_attempts).ok_or(RetryPolicyError::ZeroAttempts)?;
        if max_attempts.get() > i32::MAX as u32 {
            return Err(RetryPolicyError::ExceedsDatabaseInteger);
        }
        Ok(Self { max_attempts })
    }

    pub fn max_attempts(self) -> u32 {
        self.max_attempts.get()
    }

    /// Whether the attempt budget permits another start after this many starts.
    ///
    /// A caller must separately check the failure class, job deadline, and
    /// durable state. Zero means no attempt has started, not a retry.
    pub fn may_retry_after(self, attempts_started: u32) -> bool {
        attempts_started > 0 && attempts_started < self.max_attempts.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_policy_accepts_only_database_bounded_positive_budgets() {
        assert_eq!(RetryPolicy::new(0), Err(RetryPolicyError::ZeroAttempts));
        assert_eq!(
            RetryPolicy::new(i32::MAX as u32 + 1),
            Err(RetryPolicyError::ExceedsDatabaseInteger)
        );
        assert_eq!(
            RetryPolicy::new(i32::MAX as u32).unwrap().max_attempts(),
            i32::MAX as u32
        );
    }

    #[test]
    fn first_attempt_consumes_the_budget() {
        let one_attempt = RetryPolicy::new(1).unwrap();
        assert!(!one_attempt.may_retry_after(0));
        assert!(!one_attempt.may_retry_after(1));

        let three_attempts = RetryPolicy::new(3).unwrap();
        assert!(!three_attempts.may_retry_after(0));
        assert!(three_attempts.may_retry_after(1));
        assert!(three_attempts.may_retry_after(2));
        assert!(!three_attempts.may_retry_after(3));
        assert!(!three_attempts.may_retry_after(u32::MAX));
    }
}
