ALTER TABLE scheduler_jobs
    ADD COLUMN IF NOT EXISTS max_lease_expires_at timestamptz;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_jobs'::regclass
            AND conname = 'scheduler_jobs_max_lease_deadline_check'
    ) THEN
        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_max_lease_deadline_check
            CHECK (max_lease_expires_at IS NULL OR
                (lease_token IS NOT NULL AND claimed_at IS NOT NULL
                    AND max_lease_expires_at >= lease_expires_at));
    END IF;
END $$;
