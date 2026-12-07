//! Terminal recovery when a started retry cannot fit before its deadline.

use std::{num::NonZeroU16, time::Duration};

use sqlx::PgPool;
use wdrr_scheduler_core::{
    FailedInsufficientWindowLease, InsufficientWindowEvent, InsufficientWindowRecoveryBatch,
    InsufficientWindowRecoveryError, InsufficientWindowRecoveryFuture,
    InsufficientWindowRecoveryRepository, OutboxLimits, RetryPolicy,
};

use crate::{
    TransactionRetryPolicy, exhausted_lease_recovery::PostgresExhaustedLeaseRecoveryRepository,
};

#[derive(Clone)]
pub struct PostgresInsufficientWindowRecoveryRepository {
    terminal: PostgresExhaustedLeaseRecoveryRepository,
}

impl PostgresInsufficientWindowRecoveryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            terminal: PostgresExhaustedLeaseRecoveryRepository::new(pool),
        }
    }

    /// Retry confirmed aborts per terminal candidate, preserving earlier commits.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            terminal: PostgresExhaustedLeaseRecoveryRepository::with_transaction_retry(
                pool, policy,
            ),
        }
    }
}

impl InsufficientWindowRecoveryRepository for PostgresInsufficientWindowRecoveryRepository {
    fn fail_insufficient_window<'a>(
        &'a self,
        limit: NonZeroU16,
        policy: RetryPolicy,
        delay: Duration,
        event: &'a InsufficientWindowEvent,
        outbox_limits: OutboxLimits,
    ) -> InsufficientWindowRecoveryFuture<'a> {
        Box::pin(async move {
            let delay_us = i64::try_from(delay.as_micros())
                .ok()
                .filter(|value| *value > 0)
                .ok_or(InsufficientWindowRecoveryError::InvalidDelay)?;
            self.terminal
                .fail_insufficient_window_inner(limit, policy, delay_us, event, outbox_limits)
                .await
                .map(|rows| InsufficientWindowRecoveryBatch {
                    failed: rows
                        .into_iter()
                        .map(|row| FailedInsufficientWindowLease {
                            job_id: row.job_id,
                            delivery_id: row.delivery_id,
                            transition_version: row.transition_version,
                        })
                        .collect(),
                })
                .map_err(|error| match error {
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::BodyTooLarge => {
                        InsufficientWindowRecoveryError::BodyTooLarge
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::VersionExhausted => {
                        InsufficientWindowRecoveryError::VersionExhausted
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::InconsistentState => {
                        InsufficientWindowRecoveryError::InconsistentState
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::Unavailable => {
                        InsufficientWindowRecoveryError::Unavailable
                    }
                })
        })
    }
}
