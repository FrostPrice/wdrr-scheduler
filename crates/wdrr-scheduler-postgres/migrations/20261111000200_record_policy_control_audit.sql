ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_partition_mode text,
    ADD COLUMN IF NOT EXISTS corrected_partition_mode text,
    ADD COLUMN IF NOT EXISTS previous_queue_weight bigint,
    ADD COLUMN IF NOT EXISTS corrected_queue_weight bigint;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_policy_control_values_check'
    ) THEN
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_policy_control_values_check CHECK (
                (action = 'partition-pause-changed' AND scope = 'partition'
                    AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                    AND previous_partition_mode IS NOT NULL AND corrected_partition_mode IS NOT NULL
                    AND previous_partition_mode IN ('active', 'paused')
                    AND corrected_partition_mode IN ('active', 'paused')
                    AND previous_partition_mode <> corrected_partition_mode
                    AND previous_queue_weight IS NULL AND corrected_queue_weight IS NULL)
                OR (action = 'queue-weight-changed' AND scope = 'partition'
                    AND effective_user IS NOT NULL AND job_id IS NULL AND reason IS NOT NULL
                    AND previous_queue_weight IS NOT NULL AND corrected_queue_weight IS NOT NULL
                    AND previous_queue_weight BETWEEN 1 AND 2147483647
                    AND corrected_queue_weight BETWEEN 1 AND 2147483647
                    AND previous_queue_weight <> corrected_queue_weight
                    AND previous_partition_mode IS NULL AND corrected_partition_mode IS NULL)
                OR (action NOT IN ('partition-pause-changed', 'queue-weight-changed')
                    AND previous_partition_mode IS NULL AND corrected_partition_mode IS NULL
                    AND previous_queue_weight IS NULL AND corrected_queue_weight IS NULL)
            );
    END IF;
END
$$;
