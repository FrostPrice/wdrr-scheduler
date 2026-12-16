//! FIFO membership for releasing a token-fenced lease.

use sqlx::{Postgres, Row, Transaction, postgres::PgRow};

use crate::transaction_retry::TransactionFailure;

pub(crate) struct LeasePosition {
    pub(crate) is_head: bool,
    pub(crate) head_after_terminal: Option<i64>,
}

/// The caller has locked partition, queue and job and matched the lease and
/// queue identity. Repair can move the head ahead of that lease. The queue
/// lock stabilizes membership, so no second job lock is needed. The first
/// two active rows suffice even if the leased job is much farther back.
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
    let active: Vec<i64> = sqlx::query_scalar(
        "SELECT user_sequence FROM scheduler_jobs
         WHERE namespace=$1 AND tenant=$2 AND provider=$3 AND effective_user=$4
           AND state IN ('pending', 'leased', 'retry_wait')
         ORDER BY user_sequence LIMIT 2",
    )
    .bind(job.try_get::<&str, _>("namespace").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("tenant").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("provider").map_err(invalid)?)
    .bind(job.try_get::<&str, _>("effective_user").map_err(invalid)?)
    .fetch_all(&mut **tx)
    .await
    .map_err(TransactionFailure::Storage)?;
    if active.first() != Some(&head)
        || head > sequence
        || pending <= 0
        || (pending == 1) != (active.len() == 1)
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
