//! Bounded recovery of expired, unstarted worker handoffs.

use std::num::NonZeroU16;

use sqlx::{PgPool, Row};
use wdrr_scheduler_core::{
    EffectiveUserId, HandoffRecoveryBatch, HandoffRecoveryError, HandoffRecoveryFuture,
    HandoffRecoveryRepository, JobId, LeaseToken, NamespaceId, PartitionKey, ProviderId,
    RecoveredHandoff, TenantId, WorkerId,
};

use crate::{
    TransactionRetryPolicy,
    dispatch::decline::{PostgresDeclineRepository, ReleaseOutcome},
};

#[derive(Clone)]
pub struct PostgresHandoffRecoveryRepository {
    pool: PgPool,
    decline: PostgresDeclineRepository,
}

impl PostgresHandoffRecoveryRepository {
    pub fn new(pool: PgPool) -> Self {
        Self {
            decline: PostgresDeclineRepository::new(pool.clone()),
            pool,
        }
    }

    /// Retry confirmed aborts per handoff release, preserving prior batch commits.
    pub fn with_transaction_retry(pool: PgPool, policy: TransactionRetryPolicy) -> Self {
        Self {
            decline: PostgresDeclineRepository::with_transaction_retry(pool.clone(), policy),
            pool,
        }
    }

    async fn recover_inner(
        &self,
        limit: NonZeroU16,
    ) -> Result<HandoffRecoveryBatch, HandoffRecoveryError> {
        // Discovery takes no job lock. Each candidate is rechecked under the
        // partition, queue, and job locks by the shared release transaction.
        let candidates = sqlx::query(
            "SELECT namespace, tenant, provider, effective_user, job_id, lease_owner, lease_token \
             FROM scheduler_jobs WHERE state = 'leased' AND attempt_started_at IS NULL \
             AND handoff_expires_at <= statement_timestamp() \
             AND expires_at > statement_timestamp() AND NOT cancellation_requested \
             ORDER BY handoff_expires_at, job_id LIMIT $1",
        )
        .bind(i64::from(limit.get()))
        .fetch_all(&self.pool)
        .await
        .map_err(unavailable)?;
        let mut recovered = Vec::with_capacity(candidates.len());
        for row in candidates {
            let key = PartitionKey::new(
                NamespaceId::new(
                    row.try_get::<String, _>("namespace")
                        .map_err(inconsistent)?,
                )
                .map_err(|_| HandoffRecoveryError::InconsistentState)?,
                TenantId::new(row.try_get::<String, _>("tenant").map_err(inconsistent)?)
                    .map_err(|_| HandoffRecoveryError::InconsistentState)?,
                ProviderId::new(row.try_get::<String, _>("provider").map_err(inconsistent)?)
                    .map_err(|_| HandoffRecoveryError::InconsistentState)?,
            );
            let user = EffectiveUserId::new(
                row.try_get::<String, _>("effective_user")
                    .map_err(inconsistent)?,
            )
            .map_err(|_| HandoffRecoveryError::InconsistentState)?;
            let job_id = JobId::new(row.try_get::<String, _>("job_id").map_err(inconsistent)?)
                .map_err(|_| HandoffRecoveryError::InconsistentState)?;
            let worker = WorkerId::new(
                row.try_get::<Option<String>, _>("lease_owner")
                    .map_err(inconsistent)?
                    .ok_or(HandoffRecoveryError::InconsistentState)?,
            )
            .map_err(|_| HandoffRecoveryError::InconsistentState)?;
            let token = LeaseToken::new(
                row.try_get::<Option<String>, _>("lease_token")
                    .map_err(inconsistent)?
                    .ok_or(HandoffRecoveryError::InconsistentState)?,
            )
            .map_err(|_| HandoffRecoveryError::InconsistentState)?;
            match self
                .decline
                .release(&key, &user, &job_id, &worker, &token, true)
                .await
                .map_err(|error| match error {
                    wdrr_scheduler_core::DeclineError::InconsistentState => {
                        HandoffRecoveryError::InconsistentState
                    }
                    wdrr_scheduler_core::DeclineError::Unavailable => {
                        HandoffRecoveryError::Unavailable
                    }
                })? {
                ReleaseOutcome::Released(truncated_credit) => recovered.push(RecoveredHandoff {
                    job_id,
                    truncated_credit,
                }),
                ReleaseOutcome::Stale
                | ReleaseOutcome::AlreadyStarted
                | ReleaseOutcome::CancellationRequested
                | ReleaseOutcome::NotDue => {
                    // Another actor won the race, or a terminal transition is needed.
                }
            }
        }
        Ok(HandoffRecoveryBatch { recovered })
    }
}

impl HandoffRecoveryRepository for PostgresHandoffRecoveryRepository {
    fn recover_expired(&self, limit: NonZeroU16) -> HandoffRecoveryFuture<'_> {
        Box::pin(self.recover_inner(limit))
    }
}

fn unavailable(_: sqlx::Error) -> HandoffRecoveryError {
    HandoffRecoveryError::Unavailable
}

fn inconsistent(_: sqlx::Error) -> HandoffRecoveryError {
    HandoffRecoveryError::InconsistentState
}
