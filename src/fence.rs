use std::error::Error;
use std::fmt::{self, Display};
use std::num::NonZeroU64;

/// A persisted coordinator generation for one fairness partition.
///
/// A fence is not a job lease token. PostgreSQL owns incrementing and checking
/// it; this value type only rejects values the durable schema cannot store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchedulerFence(NonZeroU64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FenceError {
    NonPositive,
    ExceedsDatabaseInteger,
}

impl Display for FenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonPositive => f.write_str("scheduler fence must be positive"),
            Self::ExceedsDatabaseInteger => {
                f.write_str("scheduler fence exceeds a PostgreSQL BIGINT")
            }
        }
    }
}

impl Error for FenceError {}

impl SchedulerFence {
    pub fn new(value: u64) -> Result<Self, FenceError> {
        let value = NonZeroU64::new(value).ok_or(FenceError::NonPositive)?;
        if value.get() > i64::MAX as u64 {
            return Err(FenceError::ExceedsDatabaseInteger);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }
}

impl TryFrom<i64> for SchedulerFence {
    type Error = FenceError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        let value = u64::try_from(value).map_err(|_| FenceError::NonPositive)?;
        Self::new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fence_accepts_only_positive_database_integers() {
        assert_eq!(SchedulerFence::new(0), Err(FenceError::NonPositive));
        assert_eq!(SchedulerFence::try_from(-1), Err(FenceError::NonPositive));
        assert_eq!(SchedulerFence::try_from(0), Err(FenceError::NonPositive));
        assert_eq!(
            SchedulerFence::new(i64::MAX as u64 + 1),
            Err(FenceError::ExceedsDatabaseInteger)
        );
        assert_eq!(
            SchedulerFence::try_from(i64::MAX).unwrap().get(),
            i64::MAX as u64
        );
    }

    #[test]
    fn fences_keep_generation_order() {
        assert!(SchedulerFence::new(2).unwrap() > SchedulerFence::new(1).unwrap());
    }
}
