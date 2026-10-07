ALTER TABLE scheduler_jobs ADD COLUMN IF NOT EXISTS quarantine_source_job_id text
    REFERENCES scheduler_jobs (job_id);
CREATE UNIQUE INDEX IF NOT EXISTS scheduler_jobs_one_quarantine_successor
    ON scheduler_jobs (quarantine_source_job_id)
    WHERE quarantine_source_job_id IS NOT NULL;
