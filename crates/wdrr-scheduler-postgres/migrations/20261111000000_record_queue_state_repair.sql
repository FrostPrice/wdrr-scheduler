ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_queue_head bigint,
    ADD COLUMN IF NOT EXISTS corrected_queue_head bigint,
    ADD COLUMN IF NOT EXISTS previous_queue_pending bigint,
    ADD COLUMN IF NOT EXISTS corrected_queue_pending bigint;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_queue_repair_values_check'
    ) THEN
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_queue_repair_values_check CHECK (
                (action = 'queue-state-repaired' AND scope = 'partition'
                    AND effective_user IS NOT NULL AND job_id IS NULL AND reason IS NOT NULL
                    AND previous_queue_pending IS NOT NULL AND corrected_queue_pending IS NOT NULL
                    AND previous_queue_pending >= 0 AND corrected_queue_pending >= 0
                    AND (previous_queue_head IS NULL OR previous_queue_head > 0)
                    AND (corrected_queue_head IS NULL OR corrected_queue_head > 0)
                    AND ((previous_queue_pending = 0) = (previous_queue_head IS NULL))
                    AND ((corrected_queue_pending = 0) = (corrected_queue_head IS NULL))
                    AND (previous_queue_pending, previous_queue_head)
                        IS DISTINCT FROM (corrected_queue_pending, corrected_queue_head))
                OR (action <> 'queue-state-repaired'
                    AND previous_queue_pending IS NULL AND corrected_queue_pending IS NULL
                    AND previous_queue_head IS NULL AND corrected_queue_head IS NULL)
            );
    END IF;
END
$$;
