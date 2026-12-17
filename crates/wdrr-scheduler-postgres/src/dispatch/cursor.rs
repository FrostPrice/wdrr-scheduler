//! Shared, partition-locked traversal for preparation and claim.
use crate::transaction_retry::TransactionFailure;
use sqlx::{Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{CoordinatorId, PartitionKey, SchedulerFence};

pub(super) struct Cursor {
    pub position: Option<i64>,
    pub turn: i64,
    pub end: Option<i64>,
}

impl Cursor {
    pub fn read(partition: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            position: partition.try_get("ring_cursor")?,
            turn: partition.try_get("ring_turn")?,
            end: partition.try_get("ring_turn_end")?,
        })
    }

    /// Save a visit without reserving capacity, subject to a final live fence check.
    pub async fn persist<E>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        key: &PartitionKey,
        owner: &CoordinatorId,
        fence: SchedulerFence,
    ) -> Result<bool, TransactionFailure<E>> {
        let expiry: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
            "UPDATE scheduler_partitions SET ring_cursor = $4, ring_turn = $5, ring_turn_end=$8 \
                 WHERE namespace = $1 AND tenant = $2 AND provider = $3 \
                 AND coordinator_owner = $6 AND coordinator_fence = $7 \
                 AND coordinator_expires_at > clock_timestamp() RETURNING coordinator_expires_at",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .bind(self.position)
        .bind(self.turn)
        .bind(owner.as_str())
        .bind(fence.get() as i64)
        .bind(self.end)
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some(expiry) = expiry else {
            return Ok(false);
        };
        // A cursor write can stall after its WHERE-clause fence check.
        let after: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&mut **tx)
            .await
            .map_err(TransactionFailure::Storage)?;
        Ok(expiry > after)
    }

    /// Resume at the saved position or advance past it. Snapshot the tail
    /// only on entry to a turn, even across transactions and fence changes.
    pub async fn seek<E>(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        key: &PartitionKey,
        advance: bool,
        overflow: E,
    ) -> Result<Option<(i64, String)>, TransactionFailure<E>> {
        if let (Some(position), Some(end)) = (self.position, self.end) {
            let comparison = if advance { ">" } else { ">=" };
            let query = format!(
                "SELECT ring_position, effective_user FROM scheduler_user_queues \
                 WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND pending_count>0 AND NOT held \
                 AND ring_position {comparison} $4 AND ring_position <= $5 ORDER BY ring_position LIMIT 1"
            );
            let next: Option<(i64, String)> = sqlx::query_as(&query)
                .bind(key.namespace.as_str())
                .bind(key.tenant.as_str())
                .bind(key.provider.as_str())
                .bind(position)
                .bind(end)
                .fetch_optional(&mut **tx)
                .await
                .map_err(TransactionFailure::Storage)?;
            if let Some((position, user)) = next {
                self.position = Some(position);
                return Ok(Some((position, user)));
            }
        }
        // Both endpoints are bounded index probes on the active ring.
        let first: Option<(i64, String, i64)> = sqlx::query_as(
            "SELECT ring_position,effective_user, \
             (SELECT ring_position FROM scheduler_user_queues \
              WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND pending_count>0 AND NOT held \
              ORDER BY ring_position DESC LIMIT 1) AS turn_end \
             FROM scheduler_user_queues \
             WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND pending_count>0 AND NOT held \
             ORDER BY ring_position LIMIT 1",
        )
        .bind(key.namespace.as_str())
        .bind(key.tenant.as_str())
        .bind(key.provider.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(TransactionFailure::Storage)?;
        let Some((position, user, end)) = first else {
            self.position = None;
            self.end = None;
            return Ok(None);
        };
        if self.position.is_some() {
            self.turn = self
                .turn
                .checked_add(1)
                .ok_or(TransactionFailure::Domain(overflow))?;
        }
        self.position = Some(position);
        self.end = Some(end);
        Ok(Some((position, user)))
    }
}
