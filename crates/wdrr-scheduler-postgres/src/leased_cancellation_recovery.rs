//! Terminal recovery after a requested worker cancellation becomes lease safe.

use std::num::NonZeroU16;

use sqlx::PgPool;
use wdrr_scheduler_core::{
    CancellationEvent, CancelledLeasedJob, LeasedCancellationBatch, LeasedCancellationError,
    LeasedCancellationFuture, LeasedCancellationRecoveryRepository, OutboxLimits,
};

use crate::{
    TransactionRetryPolicy, exhausted_lease_recovery::PostgresExhaustedLeaseRecoveryRepository,
};

#[derive(Clone)]
pub struct PostgresLeasedCancellationRecoveryRepository {
    terminal: PostgresExhaustedLeaseRecoveryRepository,
}

impl PostgresLeasedCancellationRecoveryRepository {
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

impl LeasedCancellationRecoveryRepository for PostgresLeasedCancellationRecoveryRepository {
    fn recover_requested<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a CancellationEvent,
        outbox_limits: OutboxLimits,
    ) -> LeasedCancellationFuture<'a> {
        Box::pin(async move {
            self.terminal
                .recover_cancellation_inner(limit, event, outbox_limits)
                .await
                .map(|rows| LeasedCancellationBatch {
                    cancelled: rows
                        .into_iter()
                        .map(|row| CancelledLeasedJob {
                            job_id: row.job_id,
                            delivery_id: row.delivery_id,
                            transition_version: row.transition_version,
                        })
                        .collect(),
                })
                .map_err(|error| match error {
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::BodyTooLarge => {
                        LeasedCancellationError::BodyTooLarge
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::VersionExhausted => {
                        LeasedCancellationError::VersionExhausted
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::InconsistentState => {
                        LeasedCancellationError::InconsistentState
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::Unavailable => {
                        LeasedCancellationError::Unavailable
                    }
                })
        })
    }
}
