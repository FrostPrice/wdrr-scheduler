-- A reduced ceiling blocks new claims; existing reservations remain valid.
ALTER TABLE scheduler_partitions
    DROP CONSTRAINT IF EXISTS scheduler_partitions_initial_concurrency_check;

ALTER TABLE scheduler_partitions
    ADD COLUMN IF NOT EXISTS provider_concurrency_version bigint NOT NULL DEFAULT 1;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_partitions'::regclass
        AND conname = 'scheduler_partitions_concurrency_version_check') THEN
        ALTER TABLE scheduler_partitions ADD CONSTRAINT scheduler_partitions_concurrency_version_check
            CHECK (provider_concurrency_version > 0);
    END IF;
END
$$;

ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_drain_mode text,
    ADD COLUMN IF NOT EXISTS corrected_drain_mode text,
    ADD COLUMN IF NOT EXISTS previous_max_in_flight bigint,
    ADD COLUMN IF NOT EXISTS corrected_max_in_flight bigint,
    ADD COLUMN IF NOT EXISTS previous_concurrency_version bigint,
    ADD COLUMN IF NOT EXISTS corrected_concurrency_version bigint;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_drain_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_drain_values_check CHECK (
            (action = 'partition-drain-changed' AND scope = 'partition'
                AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                AND previous_drain_mode IS NOT NULL AND corrected_drain_mode IS NOT NULL
                AND ((previous_drain_mode IN ('active', 'paused') AND corrected_drain_mode = 'draining')
                    OR (previous_drain_mode = 'draining' AND corrected_drain_mode = 'active')))
            OR (action <> 'partition-drain-changed'
                AND previous_drain_mode IS NULL AND corrected_drain_mode IS NULL)
        );
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_concurrency_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_concurrency_values_check CHECK (
            (action = 'provider-concurrency-changed' AND scope = 'partition'
                AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                AND previous_max_in_flight IS NOT NULL AND corrected_max_in_flight IS NOT NULL
                AND previous_max_in_flight BETWEEN 1 AND 2147483647
                AND corrected_max_in_flight BETWEEN 1 AND 2147483647
                AND previous_max_in_flight <> corrected_max_in_flight
                AND previous_concurrency_version IS NOT NULL AND corrected_concurrency_version IS NOT NULL
                AND previous_concurrency_version > 0 AND corrected_concurrency_version > 0
                AND corrected_concurrency_version - previous_concurrency_version = 1)
            OR (action <> 'provider-concurrency-changed'
                AND previous_max_in_flight IS NULL AND corrected_max_in_flight IS NULL
                AND previous_concurrency_version IS NULL AND corrected_concurrency_version IS NULL)
        );
    END IF;
END
$$;
