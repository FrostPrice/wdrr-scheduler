ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_pending_count bigint,
    ADD COLUMN IF NOT EXISTS corrected_pending_count bigint,
    ADD COLUMN IF NOT EXISTS previous_in_flight bigint,
    ADD COLUMN IF NOT EXISTS corrected_in_flight bigint,
    ADD COLUMN IF NOT EXISTS previous_unstarted bigint,
    ADD COLUMN IF NOT EXISTS corrected_unstarted bigint;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_counter_repair_values_check'
    ) THEN
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_counter_repair_values_check CHECK (
                (action = 'partition-counters-repaired' AND scope = 'partition'
                    AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                    AND previous_pending_count IS NOT NULL AND corrected_pending_count IS NOT NULL
                    AND previous_in_flight IS NOT NULL AND corrected_in_flight IS NOT NULL
                    AND previous_unstarted IS NOT NULL AND corrected_unstarted IS NOT NULL
                    AND previous_pending_count >= 0 AND corrected_pending_count >= 0
                    AND previous_in_flight >= 0 AND corrected_in_flight >= 0
                    AND previous_unstarted >= 0 AND corrected_unstarted >= 0
                    AND previous_unstarted <= previous_in_flight
                    AND corrected_unstarted <= corrected_in_flight
                    AND corrected_in_flight <= corrected_pending_count
                    AND (previous_pending_count, previous_in_flight, previous_unstarted)
                        <> (corrected_pending_count, corrected_in_flight, corrected_unstarted))
                OR (action = 'global-capacity-repaired' AND scope = 'global'
                    AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                    AND previous_pending_count IS NOT NULL AND corrected_pending_count IS NOT NULL
                    AND previous_pending_count >= 0 AND corrected_pending_count >= 0
                    AND previous_pending_count <> corrected_pending_count
                    AND previous_in_flight IS NULL AND corrected_in_flight IS NULL
                    AND previous_unstarted IS NULL AND corrected_unstarted IS NULL)
                OR (action NOT IN ('partition-counters-repaired', 'global-capacity-repaired')
                    AND previous_pending_count IS NULL AND corrected_pending_count IS NULL
                    AND previous_in_flight IS NULL AND corrected_in_flight IS NULL
                    AND previous_unstarted IS NULL AND corrected_unstarted IS NULL)
            );
    END IF;
END
$$;
