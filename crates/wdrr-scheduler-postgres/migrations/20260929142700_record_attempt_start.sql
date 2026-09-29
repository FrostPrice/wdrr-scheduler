ALTER TABLE scheduler_jobs
    ADD COLUMN IF NOT EXISTS start_budget_us bigint,
    ADD COLUMN IF NOT EXISTS claim_rate_scope text,
    ADD COLUMN IF NOT EXISTS claim_rate_policy_version bigint,
    ADD COLUMN IF NOT EXISTS attempt_started_at timestamptz;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_jobs'::regclass
            AND conname = 'scheduler_jobs_attempt_start_check'
    ) THEN
        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_attempt_start_check
            CHECK ((start_budget_us IS NULL OR start_budget_us > 0)
                AND (claim_rate_scope IS NULL OR claim_rate_scope IN
                    ('provider', 'tenant', 'namespace'))
                AND (claim_rate_policy_version IS NULL OR claim_rate_policy_version > 0)
                AND (attempt_started_at IS NULL OR lease_token IS NOT NULL));
    END IF;
END $$;
