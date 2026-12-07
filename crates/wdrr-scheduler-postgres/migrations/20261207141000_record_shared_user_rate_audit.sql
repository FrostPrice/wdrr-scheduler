ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS user_rate_scope text,
    ADD COLUMN IF NOT EXISTS previous_user_interval_us bigint,
    ADD COLUMN IF NOT EXISTS corrected_user_interval_us bigint,
    ADD COLUMN IF NOT EXISTS previous_user_rate_version bigint,
    ADD COLUMN IF NOT EXISTS corrected_user_rate_version bigint,
    ADD COLUMN IF NOT EXISTS previous_user_next_slot_at timestamptz,
    ADD COLUMN IF NOT EXISTS corrected_user_next_slot_at timestamptz,
    ADD COLUMN IF NOT EXISTS user_rate_last_start_at timestamptz;

-- Replace only the named scope constraint; retain every action/value constraint.
ALTER TABLE scheduler_audit DROP CONSTRAINT IF EXISTS scheduler_audit_scope_check;
ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_scope_check CHECK (
    (scope = 'partition' AND namespace IS NOT NULL
        AND tenant IS NOT NULL AND provider IS NOT NULL)
    OR (scope = 'global' AND namespace IS NULL AND tenant IS NULL AND provider IS NULL)
    OR (scope = 'user-rate' AND action = 'user-rate-changed'
        AND namespace IS NOT NULL AND effective_user IS NOT NULL
        AND user_rate_scope IS NOT NULL
        AND ((user_rate_scope = 'provider' AND tenant IS NOT NULL AND provider IS NOT NULL)
          OR (user_rate_scope = 'tenant' AND tenant IS NOT NULL AND provider IS NULL)
          OR (user_rate_scope = 'namespace' AND tenant IS NULL AND provider IS NULL)))
);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_user_rate_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_user_rate_values_check CHECK (
            (action = 'user-rate-changed' AND scope = 'user-rate'
                AND job_id IS NULL AND reason IS NOT NULL
                AND previous_user_interval_us IS NOT NULL AND corrected_user_interval_us IS NOT NULL
                AND previous_user_interval_us > 0 AND corrected_user_interval_us > 0
                AND previous_user_interval_us <> corrected_user_interval_us
                AND previous_user_rate_version IS NOT NULL AND corrected_user_rate_version IS NOT NULL
                AND previous_user_rate_version > 0 AND corrected_user_rate_version > 0
                AND corrected_user_rate_version - previous_user_rate_version = 1
                AND corrected_user_next_slot_at IS NOT NULL
                AND (previous_user_next_slot_at IS NULL OR corrected_user_next_slot_at >= previous_user_next_slot_at)
                AND (user_rate_last_start_at IS NULL OR corrected_user_next_slot_at >= user_rate_last_start_at))
            OR (action <> 'user-rate-changed' AND user_rate_scope IS NULL
                AND previous_user_interval_us IS NULL AND corrected_user_interval_us IS NULL
                AND previous_user_rate_version IS NULL AND corrected_user_rate_version IS NULL
                AND previous_user_next_slot_at IS NULL AND corrected_user_next_slot_at IS NULL
                AND user_rate_last_start_at IS NULL)
        );
    END IF;
END
$$;
