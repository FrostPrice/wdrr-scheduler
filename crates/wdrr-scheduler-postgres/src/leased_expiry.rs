//! Business-deadline expiry after a worker lease has elapsed.

use std::num::NonZeroU16;

use sqlx::PgPool;
use wdrr_scheduler_core::{
    ExpiredLeasedJob, LeasedExpiryBatch, LeasedExpiryError, LeasedExpiryEvent, LeasedExpiryFuture,
    LeasedExpiryRepository, OutboxLimits,
};

use crate::{
    TransactionRetryPolicy, exhausted_lease_recovery::PostgresExhaustedLeaseRecoveryRepository,
};

#[derive(Clone)]
pub struct PostgresLeasedExpiryRepository {
    terminal: PostgresExhaustedLeaseRecoveryRepository,
}

impl PostgresLeasedExpiryRepository {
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

impl LeasedExpiryRepository for PostgresLeasedExpiryRepository {
    fn expire_due<'a>(
        &'a self,
        limit: NonZeroU16,
        event: &'a LeasedExpiryEvent,
        outbox_limits: OutboxLimits,
    ) -> LeasedExpiryFuture<'a> {
        Box::pin(async move {
            self.terminal
                .expire_deadline_inner(limit, event, outbox_limits)
                .await
                .map(|rows| LeasedExpiryBatch {
                    expired: rows
                        .into_iter()
                        .map(|row| ExpiredLeasedJob {
                            job_id: row.job_id,
                            delivery_id: row.delivery_id,
                            transition_version: row.transition_version,
                        })
                        .collect(),
                })
                .map_err(|error| match error {
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::BodyTooLarge => {
                        LeasedExpiryError::BodyTooLarge
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::VersionExhausted => {
                        LeasedExpiryError::VersionExhausted
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::InconsistentState => {
                        LeasedExpiryError::InconsistentState
                    }
                    wdrr_scheduler_core::ExhaustedLeaseRecoveryError::Unavailable => {
                        LeasedExpiryError::Unavailable
                    }
                })
        })
    }
}
