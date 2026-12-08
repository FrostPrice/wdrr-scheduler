//! Shared result types for queue and partition policy controls.
use std::{error::Error, fmt, future::Future, pin::Pin};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyControlError {
    InconsistentState,
    Unavailable,
}
impl fmt::Display for PolicyControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InconsistentState => "policy control found inconsistent state",
            Self::Unavailable => "policy control unavailable",
        })
    }
}
impl Error for PolicyControlError {}
pub type PolicyControlFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, PolicyControlError>> + Send + 'a>>;
