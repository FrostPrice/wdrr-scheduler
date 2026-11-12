-- Bootstrap the legacy rate anchor once. Replaying must preserve a null
-- anchor on a never-started partition whose policy has since been updated.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = 'scheduler_partitions'::regclass
          AND attname = 'provider_last_start_at' AND NOT attisdropped
    ) THEN
        ALTER TABLE scheduler_partitions ADD COLUMN provider_last_start_at timestamptz;
        UPDATE scheduler_partitions
        SET provider_last_start_at = provider_next_slot_at
            - provider_start_interval_us * interval '1 microsecond'
        WHERE provider_next_slot_at IS NOT NULL;
    END IF;
END
$$;
ALTER TABLE scheduler_partitions
    ADD COLUMN IF NOT EXISTS provider_rate_version bigint NOT NULL DEFAULT 1;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_partitions'::regclass
        AND conname = 'scheduler_partitions_provider_rate_metadata_check') THEN
        ALTER TABLE scheduler_partitions ADD CONSTRAINT scheduler_partitions_provider_rate_metadata_check
            CHECK (provider_rate_version > 0 AND (provider_last_start_at IS NULL
                OR (provider_next_slot_at IS NOT NULL AND provider_last_start_at <= provider_next_slot_at)));
    END IF;
END
$$;

ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS previous_provider_interval_us bigint,
    ADD COLUMN IF NOT EXISTS corrected_provider_interval_us bigint,
    ADD COLUMN IF NOT EXISTS previous_provider_rate_version bigint,
    ADD COLUMN IF NOT EXISTS corrected_provider_rate_version bigint,
    ADD COLUMN IF NOT EXISTS previous_provider_next_slot_at timestamptz,
    ADD COLUMN IF NOT EXISTS corrected_provider_next_slot_at timestamptz,
    ADD COLUMN IF NOT EXISTS provider_rate_last_start_at timestamptz;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_provider_rate_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_provider_rate_values_check CHECK (
            (action = 'provider-rate-changed' AND scope = 'partition'
                AND effective_user IS NULL AND job_id IS NULL AND reason IS NOT NULL
                AND previous_provider_interval_us IS NOT NULL AND corrected_provider_interval_us IS NOT NULL
                AND previous_provider_interval_us > 0 AND corrected_provider_interval_us > 0
                AND previous_provider_interval_us <> corrected_provider_interval_us
                AND previous_provider_rate_version IS NOT NULL AND corrected_provider_rate_version IS NOT NULL
                AND previous_provider_rate_version > 0 AND corrected_provider_rate_version > 0
                AND corrected_provider_rate_version - previous_provider_rate_version = 1
                AND corrected_provider_next_slot_at IS NOT NULL
                AND (previous_provider_next_slot_at IS NULL OR corrected_provider_next_slot_at >= previous_provider_next_slot_at)
                AND (provider_rate_last_start_at IS NULL OR corrected_provider_next_slot_at >= provider_rate_last_start_at))
            OR (action <> 'provider-rate-changed'
                AND previous_provider_interval_us IS NULL AND corrected_provider_interval_us IS NULL
                AND previous_provider_rate_version IS NULL AND corrected_provider_rate_version IS NULL
                AND previous_provider_next_slot_at IS NULL AND corrected_provider_next_slot_at IS NULL
                AND provider_rate_last_start_at IS NULL)
        );
    END IF;
END
$$;
