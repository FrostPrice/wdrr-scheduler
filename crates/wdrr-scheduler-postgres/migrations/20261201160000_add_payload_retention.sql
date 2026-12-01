-- No retention defaults: migration records conservative eligibility anchors only.
ALTER TABLE scheduler_jobs
    ADD COLUMN IF NOT EXISTS terminal_at timestamptz,
    ADD COLUMN IF NOT EXISTS payload_scrubbed_at timestamptz,
    ADD COLUMN IF NOT EXISTS payload_digest bytea;
ALTER TABLE scheduler_outbox ADD COLUMN IF NOT EXISTS body_scrubbed_at timestamptz;
ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS retention_delivery_id text,
    ADD COLUMN IF NOT EXISTS retention_window_us bigint,
    ADD COLUMN IF NOT EXISTS retention_removed_bytes bigint;

UPDATE scheduler_jobs SET terminal_at = clock_timestamp()
WHERE state IN ('succeeded', 'failed', 'expired', 'cancelled') AND terminal_at IS NULL;

CREATE OR REPLACE FUNCTION scheduler_record_terminal_time() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('succeeded', 'failed', 'expired', 'cancelled') THEN
        IF TG_OP = 'INSERT' THEN
            NEW.terminal_at := clock_timestamp();
        ELSIF OLD.state IS DISTINCT FROM NEW.state THEN
            NEW.terminal_at := clock_timestamp();
        ELSE
            NEW.terminal_at := OLD.terminal_at;
        END IF;
    ELSE
        NEW.terminal_at := NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER scheduler_terminal_time
    BEFORE INSERT OR UPDATE OF state ON scheduler_jobs
    FOR EACH ROW EXECUTE FUNCTION scheduler_record_terminal_time();

DO $$
DECLARE constraint_name text;
BEGIN
    -- Replace the original unnamed payload-shape check, not kind/version checks.
    FOR constraint_name IN SELECT conname FROM pg_constraint
        WHERE conrelid = 'scheduler_jobs'::regclass AND contype = 'c'
        AND pg_get_constraintdef(oid) LIKE '%payload_bytes IS NOT NULL%'
        AND conname <> 'scheduler_jobs_retained_payload_check'
    LOOP
        EXECUTE format('ALTER TABLE scheduler_jobs DROP CONSTRAINT %I', constraint_name);
    END LOOP;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'scheduler_jobs'::regclass
        AND conname = 'scheduler_jobs_retained_payload_check') THEN
        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_retained_payload_check CHECK (
            (payload_scrubbed_at IS NULL AND payload_digest IS NULL AND (
                (payload_kind = 'inline' AND payload_bytes IS NOT NULL AND payload_reference IS NULL)
                OR (payload_kind = 'reference' AND payload_bytes IS NULL AND payload_reference IS NOT NULL
                    AND octet_length(payload_reference) BETWEEN 1 AND 255)))
            OR (payload_scrubbed_at IS NOT NULL AND isfinite(payload_scrubbed_at)
                AND payload_digest IS NOT NULL AND octet_length(payload_digest) = 32
                AND payload_bytes IS NULL AND payload_reference IS NULL
                AND state IN ('succeeded', 'failed', 'expired', 'cancelled')
                AND lease_token IS NULL AND payload_scrubbed_at >= terminal_at)
        );
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'scheduler_jobs'::regclass
        AND conname = 'scheduler_jobs_terminal_time_check') THEN
        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_terminal_time_check CHECK (
            (state IN ('succeeded', 'failed', 'expired', 'cancelled')
                AND terminal_at IS NOT NULL AND isfinite(terminal_at))
            OR (state NOT IN ('succeeded', 'failed', 'expired', 'cancelled') AND terminal_at IS NULL)
        );
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'scheduler_outbox'::regclass
        AND conname = 'scheduler_outbox_retained_body_check') THEN
        ALTER TABLE scheduler_outbox ADD CONSTRAINT scheduler_outbox_retained_body_check CHECK (
            body_scrubbed_at IS NULL OR (isfinite(body_scrubbed_at)
                AND published_at IS NOT NULL AND isfinite(published_at)
                AND body_scrubbed_at >= published_at AND octet_length(body) = 0)
        );
    END IF;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'scheduler_audit'::regclass
        AND conname = 'scheduler_audit_retention_values_check') THEN
        ALTER TABLE scheduler_audit ADD CONSTRAINT scheduler_audit_retention_values_check CHECK (
            (action IN ('job-payload-scrubbed', 'outbox-body-scrubbed') AND scope = 'partition'
                AND job_id IS NOT NULL AND effective_user IS NOT NULL AND reason IS NOT NULL
                AND retention_window_us IS NOT NULL AND retention_window_us > 0
                AND retention_removed_bytes IS NOT NULL AND retention_removed_bytes >= 0
                AND ((action = 'job-payload-scrubbed' AND retention_delivery_id IS NULL)
                    OR (action = 'outbox-body-scrubbed' AND retention_delivery_id IS NOT NULL
                        AND octet_length(retention_delivery_id) BETWEEN 1 AND 255)))
            OR (action NOT IN ('job-payload-scrubbed', 'outbox-body-scrubbed')
                AND retention_delivery_id IS NULL AND retention_window_us IS NULL AND retention_removed_bytes IS NULL)
        );
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS scheduler_jobs_retention ON scheduler_jobs (terminal_at, job_id)
    WHERE state IN ('succeeded', 'failed', 'expired', 'cancelled') AND payload_scrubbed_at IS NULL;
CREATE INDEX IF NOT EXISTS scheduler_outbox_retention ON scheduler_outbox (published_at, delivery_id)
    WHERE published_at IS NOT NULL AND body_scrubbed_at IS NULL;
CREATE INDEX IF NOT EXISTS scheduler_outbox_job_unpublished ON scheduler_outbox (job_id)
    WHERE published_at IS NULL;
