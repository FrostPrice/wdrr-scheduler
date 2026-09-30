CREATE INDEX IF NOT EXISTS scheduler_jobs_unstarted_handoff_expiry
    ON scheduler_jobs (handoff_expires_at, job_id)
    WHERE state = 'leased' AND attempt_started_at IS NULL
        AND NOT cancellation_requested;
