-- Run with claims quiesced. This is an upgrade check, never a lease release.
DO $preflight$
BEGIN
    IF to_regclass('scheduler_jobs') IS NULL THEN
        RETURN;
    END IF;

    -- Match queue::lease::position even when the unique index already
    -- exists. The first two active rows distinguish a singleton from a
    -- longer FIFO. A later lease behind a correctly stored head is valid.
    IF EXISTS (
        SELECT FROM scheduler_jobs leased
        JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user)
        CROSS JOIN LATERAL (
            SELECT min(user_sequence) AS head, count(*) AS sampled
            FROM (
                SELECT j.user_sequence FROM scheduler_jobs j
                WHERE j.namespace = leased.namespace AND j.tenant = leased.tenant
                  AND j.provider = leased.provider AND j.effective_user = leased.effective_user
                  AND j.state IN ('pending', 'leased', 'retry_wait')
                ORDER BY j.user_sequence LIMIT 2
            ) active
        ) fifo
        WHERE leased.state = 'leased'
          AND (q.head_sequence IS DISTINCT FROM fifo.head
               OR q.pending_count <= 0 OR (q.pending_count = 1) <> (fifo.sampled = 1))
    ) THEN
        RAISE EXCEPTION 'leased FIFO has inconsistent head or pending count and requires bounded queue repair before recovery'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    IF to_regclass('scheduler_jobs_one_lease_per_fifo') IS NULL AND EXISTS (
        SELECT 1 FROM scheduler_jobs
        WHERE state = 'leased'
        GROUP BY namespace, tenant, provider, effective_user
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'duplicate FIFO leases must drain through fenced recovery before migration 20261216182700'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;
END
$preflight$;
