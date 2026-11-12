ALTER TABLE scheduler_partitions
    ADD COLUMN IF NOT EXISTS unstarted_capacity_version bigint NOT NULL DEFAULT 1;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_partitions'::regclass
        AND conname = 'scheduler_partitions_unstarted_capacity_version_check') THEN
        ALTER TABLE scheduler_partitions ADD CONSTRAINT scheduler_partitions_unstarted_capacity_version_check
            CHECK (unstarted_capacity_version > 0);
    END IF;
END
$$;

ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_unstarted_capacity bigint,
    ADD COLUMN IF NOT EXISTS corrected_unstarted_capacity bigint,
    ADD COLUMN IF NOT EXISTS previous_unstarted_capacity_version bigint,
    ADD COLUMN IF NOT EXISTS corrected_unstarted_capacity_version bigint;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_unstarted_capacity_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_unstarted_capacity_values_check CHECK (
            (action = 'unstarted-capacity-changed' AND scope = 'partition'
                AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                AND previous_unstarted_capacity IS NOT NULL AND corrected_unstarted_capacity IS NOT NULL
                AND previous_unstarted_capacity BETWEEN 1 AND 2147483647
                AND corrected_unstarted_capacity BETWEEN 1 AND 2147483647
                AND previous_unstarted_capacity <> corrected_unstarted_capacity
                AND previous_unstarted_capacity_version IS NOT NULL AND corrected_unstarted_capacity_version IS NOT NULL
                AND previous_unstarted_capacity_version > 0 AND corrected_unstarted_capacity_version > 0
                AND corrected_unstarted_capacity_version - previous_unstarted_capacity_version = 1)
            OR (action <> 'unstarted-capacity-changed'
                AND previous_unstarted_capacity IS NULL AND corrected_unstarted_capacity IS NULL
                AND previous_unstarted_capacity_version IS NULL AND corrected_unstarted_capacity_version IS NULL)
        );
    END IF;
END
$$;
