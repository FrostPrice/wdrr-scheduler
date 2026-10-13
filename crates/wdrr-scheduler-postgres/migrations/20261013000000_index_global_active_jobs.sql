CREATE INDEX IF NOT EXISTS scheduler_jobs_global_active ON scheduler_jobs (job_id)
    WHERE state IN ('pending', 'leased', 'retry_wait');
