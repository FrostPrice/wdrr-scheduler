use std::{
    future::Future,
    num::{NonZeroU16, NonZeroU32},
    sync::Arc,
};
use wdrr_scheduler_core::RetryBackoff;

/// Application-owned fractions for transaction-conflict delay selection.
/// Must be quick, nonblocking, thread safe and nonpanicking. No RNG is installed.
pub trait TransactionRetryJitter: Send + Sync {
    fn next_jitter(&self) -> u64;
}

/// Explicit total transaction attempts, including the first. Only an adapter
/// that has established a known transaction abort may use this policy.
#[derive(Clone)]
pub struct TransactionRetryPolicy {
    pub max_attempts: NonZeroU16,
    pub backoff: RetryBackoff,
    pub jitter: Arc<dyn TransactionRetryJitter>,
}

impl TransactionRetryPolicy {
    pub(crate) async fn wait_after(&self, attempt: u16) {
        let delay = self.backoff.delay_after(
            NonZeroU32::new(u32::from(attempt)).expect("transaction attempts start at one"),
            self.jitter.next_jitter(),
        );
        tokio::time::sleep(delay).await;
    }
}

pub(crate) enum TransactionFailure<E> {
    Domain(E),
    Storage(sqlx::Error),
}

impl<E> From<E> for TransactionFailure<E> {
    fn from(error: E) -> Self {
        Self::Domain(error)
    }
}

pub(crate) fn known_transaction_abort(error: &sqlx::Error) -> bool {
    matches!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("40001" | "40P01")
    )
}

pub(crate) async fn retry_transaction<T, E, F, Fut>(
    policy: Option<&TransactionRetryPolicy>,
    mut operation: F,
    unavailable: impl Fn(sqlx::Error) -> E,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, TransactionFailure<E>>>,
{
    let mut attempt = 1;
    loop {
        match operation().await {
            Ok(outcome) => return Ok(outcome),
            Err(TransactionFailure::Domain(error)) => return Err(error),
            Err(TransactionFailure::Storage(error)) => {
                if let Some(policy) = policy
                    && attempt < policy.max_attempts.get()
                    && known_transaction_abort(&error)
                {
                    policy.wait_after(attempt).await;
                    attempt += 1;
                    continue;
                }
                return Err(unavailable(error));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_protocol_and_connection_failures_do_not_authorize_retry() {
        for error in [
            sqlx::Error::PoolClosed,
            sqlx::Error::PoolTimedOut,
            sqlx::Error::Protocol("synthetic private protocol detail".into()),
            sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "synthetic response loss",
            )),
        ] {
            assert!(!known_transaction_abort(&error));
        }
    }
}
