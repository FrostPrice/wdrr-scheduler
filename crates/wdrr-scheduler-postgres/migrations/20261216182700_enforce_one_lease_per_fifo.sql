-- A repaired FIFO can have a pending head ahead of an outstanding lease.
-- Keep the restriction until that lease is released, even after its expiry.
CREATE UNIQUE INDEX IF NOT EXISTS scheduler_jobs_one_lease_per_fifo
    ON scheduler_jobs (namespace, tenant, provider, effective_user)
    WHERE state = 'leased';
