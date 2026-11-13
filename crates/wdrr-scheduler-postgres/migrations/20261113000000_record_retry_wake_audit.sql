ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_retry_ready_at timestamptz,
    ADD COLUMN IF NOT EXISTS corrected_retry_ready_at timestamptz,
    ADD COLUMN IF NOT EXISTS retry_wake_transition_version bigint;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_retry_wake_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_retry_wake_values_check CHECK (
            (action = 'retry-woken' AND scope = 'partition'
                AND job_id IS NOT NULL AND effective_user IS NOT NULL AND reason IS NOT NULL
                AND previous_retry_ready_at IS NOT NULL AND corrected_retry_ready_at IS NOT NULL
                AND isfinite(previous_retry_ready_at) AND isfinite(corrected_retry_ready_at)
                AND previous_retry_ready_at > corrected_retry_ready_at
                AND retry_wake_transition_version IS NOT NULL AND retry_wake_transition_version > 0)
            OR (action <> 'retry-woken' AND previous_retry_ready_at IS NULL
                AND corrected_retry_ready_at IS NULL AND retry_wake_transition_version IS NULL)
        );
    END IF;
END
$$;
