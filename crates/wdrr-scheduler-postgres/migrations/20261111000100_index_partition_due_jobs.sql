CREATE INDEX IF NOT EXISTS scheduler_jobs_partition_due
    ON scheduler_jobs (namespace, tenant, provider, expires_at, job_id)
    WHERE state IN ('pending', 'retry_wait');
