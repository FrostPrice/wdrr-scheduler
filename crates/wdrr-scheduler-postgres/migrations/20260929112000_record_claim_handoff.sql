ALTER TABLE scheduler_jobs
    ADD COLUMN IF NOT EXISTS lease_owner text,
    ADD COLUMN IF NOT EXISTS claimed_at timestamptz;

CREATE UNIQUE INDEX IF NOT EXISTS scheduler_jobs_unique_lease_token
    ON scheduler_jobs (lease_token) WHERE lease_token IS NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_jobs'::regclass
            AND conname = 'scheduler_jobs_lease_owner_check'
    ) THEN
        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_lease_owner_check
            CHECK ((lease_token IS NULL AND lease_owner IS NULL AND claimed_at IS NULL)
                OR (lease_token IS NOT NULL AND lease_owner IS NOT NULL
                    AND octet_length(lease_owner) BETWEEN 1 AND 255
                    AND claimed_at IS NOT NULL));
    END IF;
END $$;
