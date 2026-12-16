-- Run with claims quiesced. This is an upgrade check, never a lease release.
DO $preflight$
BEGIN
    IF to_regclass('scheduler_jobs') IS NULL
       OR to_regclass('scheduler_jobs_one_lease_per_fifo') IS NOT NULL THEN
        RETURN;
    END IF;

    IF EXISTS (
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
