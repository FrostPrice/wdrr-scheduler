ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_head_sequence bigint,
    ADD COLUMN IF NOT EXISTS corrected_head_sequence bigint;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_head_repair_values_check'
    ) THEN
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_head_repair_values_check CHECK (
                (action = 'queue-head-repaired'
                    AND previous_head_sequence IS NOT NULL
                    AND corrected_head_sequence IS NOT NULL
                    AND previous_head_sequence > 0
                    AND corrected_head_sequence > 0
                    AND previous_head_sequence <> corrected_head_sequence)
                OR (action <> 'queue-head-repaired'
                    AND previous_head_sequence IS NULL
                    AND corrected_head_sequence IS NULL)
            );
    END IF;
END
$$;
