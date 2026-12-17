//! FIFO membership and handoff displacement across queue repairs.

use sqlx::{Postgres, Row, Transaction, postgres::PgRow};
use wdrr_scheduler_core::{EffectiveUserId, PartitionKey};

use crate::transaction_retry::TransactionFailure;

/// Both repair paths hold the partition and queue locks. Record a discarded
/// visit on the handoff itself before the repaired head can leave the FIFO.
pub(super) async fn mark_displaced_handoffs(
    tx: &mut Transaction<'_, Postgres>,
    key: &PartitionKey,
    user: &EffectiveUserId,
    previous: Option<i64>,
    corrected: Option<i64>,
) -> Result<(), sqlx::Error> {
    if corrected.is_none() || previous == corrected {
        return Ok(());
    }
    sqlx::query(
        "UPDATE scheduler_jobs SET handoff_displaced = true
         WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND effective_user=$4
           AND state='leased' AND attempt_started_at IS NULL AND user_sequence > $5
           AND NOT handoff_displaced",
    )
    .bind(key.namespace.as_str())
    .bind(key.tenant.as_str())
    .bind(key.provider.as_str())
    .bind(user.as_str())
    .bind(corrected)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The first two active jobs also bound the maximum count. No job can
/// occupy the gap before the successor or the unallocated sequence range.
pub(crate) fn valid_prefix(head: i64, successor: Option<i64>, next: i64, pending: i64) -> bool {
    if head <= 0 || head >= next {
        return false;
    }
    match successor {
        None => pending == 1,
        Some(second) => {
            second > head && second < next && pending >= 2 && pending - 1 <= next - second
        }
    }
}

pub(crate) struct LeasePosition {
    pub(crate) is_head: bool,
    pub(crate) head_after_terminal: Option<i64>,
}

/// The caller has locked the partition, queue and active job, checked their
/// identities and verified any required lease. The queue lock stabilizes
/// membership. The first two active rows, lease and target bound the count
/// even when a queue repair has moved the head ahead of the target.
pub(crate) async fn position<E: Copy>(
    tx: &mut Transaction<'_, Postgres>,
    queue: &PgRow,
    job: &PgRow,
    inconsistent: E,
) -> Result<LeasePosition, TransactionFailure<E>> {
    let invalid = |_| inconsistent;
    let sequence: i64 = job.try_get("user_sequence").map_err(invalid)?;
    let head = queue
        .try_get::<Option<i64>, _>("head_sequence")
        .map_err(invalid)?
        .ok_or(inconsistent)?;
    let pending: i64 = queue.try_get("pending_count").map_err(invalid)?;
    let next_sequence: i64 = queue.try_get("next_sequence").map_err(invalid)?;
    let active: Vec<i64> = sqlx::query_scalar(
        "(SELECT user_sequence FROM scheduler_jobs
          WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND effective_user=$4
            AND state IN ('pending', 'leased', 'retry_wait')
          ORDER BY user_sequence LIMIT 2)
         UNION
         (SELECT user_sequence FROM scheduler_jobs
          WHERE $5 AND namespace=$1 AND tenant=$2 AND provider=$3 AND effective_user=$4
            AND state='leased' LIMIT 1)
         ORDER BY user_sequence",
    )
    .bind(job.try_get::<&str, _>("namespace").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("tenant").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("provider").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("effective_user").map_err(invalid)?)
    // The caller already supplies the lease sequence for leased targets.
    .bind(job.try_get::<&str, _>("state").map_err(invalid)? != "leased")
    .fetch_all(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    // Count each known job once. A displaced lease can be beyond both
    // sampled rows, even when sequence gaps hide its exact position.
    let minimum_pending = active.len() as i64 + i64::from(!active.contains(&sequence));
    if active.first() != Some(&head)
        || head > sequence
        || sequence >= next_sequence
        || active.last().is_some_and(|&tail| tail >= next_sequence)
        || pending < minimum_pending
        || !valid_prefix(head, active.get(1).copied(), next_sequence, pending)
    {
        return Err(inconsistent.into());
    }
    Ok(LeasePosition {
        is_head: head == sequence,
        head_after_terminal: if head == sequence {
            active.get(1).copied()
        } else {
            Some(head)
        },
    })
}
