-- Transactional writer barrier: old audit inserts finish before the frozen bound.
-- Run through SQLx or an explicit transaction when replaying this DDL.
LOCK TABLE scheduler_audit IN SHARE ROW EXCLUSIVE MODE;

ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS reporting_source_id text,
    ADD COLUMN IF NOT EXISTS reporting_destination_id text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_reporting_configuration_check') THEN
        -- Old rows acquire NULL fields, so no historical scan is needed here.
        -- NOT VALID still enforces the constraint for every new insert/update.
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_reporting_configuration_check CHECK (
                (action = 'audit-reporting-configured' AND scope = 'global'
                    AND job_id IS NULL AND effective_user IS NULL AND reason IS NOT NULL
                    AND reporting_source_id IS NOT NULL AND reporting_destination_id IS NOT NULL
                    AND octet_length(reporting_source_id) BETWEEN 1 AND 255
                    AND octet_length(reporting_destination_id) BETWEEN 1 AND 255)
                OR (action <> 'audit-reporting-configured'
                    AND reporting_source_id IS NULL AND reporting_destination_id IS NULL)
            ) NOT VALID;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS scheduler_audit_reporting_deliveries (
    audit_id bigint PRIMARY KEY REFERENCES scheduler_audit(audit_id) ON DELETE RESTRICT,
    generation bigint NOT NULL DEFAULT 0,
    lease_expires_at timestamptz,
    published_at timestamptz,
    CONSTRAINT scheduler_audit_reporting_id_check CHECK (audit_id > 0),
    CONSTRAINT scheduler_audit_reporting_generation_check CHECK (generation >= 0),
    CONSTRAINT scheduler_audit_reporting_lease_check CHECK (
        lease_expires_at IS NULL OR (generation > 0 AND isfinite(lease_expires_at))),
    CONSTRAINT scheduler_audit_reporting_publication_check CHECK (
        published_at IS NULL OR (generation > 0 AND lease_expires_at IS NULL
            AND isfinite(published_at)))
);
CREATE INDEX IF NOT EXISTS scheduler_audit_reporting_unpublished
    ON scheduler_audit_reporting_deliveries (audit_id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS scheduler_audit_reporting_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_id text,
    destination_id text,
    backfill_through_audit_id bigint NOT NULL,
    backfill_after_audit_id bigint NOT NULL DEFAULT 0,
    backfill_complete boolean NOT NULL,
    CONSTRAINT scheduler_audit_reporting_identity_check CHECK (
        (source_id IS NULL AND destination_id IS NULL)
        OR (source_id IS NOT NULL AND destination_id IS NOT NULL
            AND octet_length(source_id) BETWEEN 1 AND 255
            AND octet_length(destination_id) BETWEEN 1 AND 255)),
    CONSTRAINT scheduler_audit_reporting_backfill_check CHECK (
        backfill_through_audit_id >= 0 AND backfill_after_audit_id >= 0
        AND backfill_after_audit_id <= backfill_through_audit_id
        AND (NOT backfill_complete OR backfill_after_audit_id = backfill_through_audit_id))
);
-- Freeze once. Replay never advances the historical boundary or resets progress.
INSERT INTO scheduler_audit_reporting_state
    (singleton, backfill_through_audit_id, backfill_after_audit_id, backfill_complete)
SELECT true, COALESCE(max(audit_id), 0), 0, COALESCE(max(audit_id), 0) = 0
FROM scheduler_audit
ON CONFLICT (singleton) DO NOTHING;

CREATE OR REPLACE FUNCTION scheduler_capture_audit_reporting()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    -- Resolve the companion table in the audit table's schema, independently
    -- of a caller's search_path. Schema is quoted; data remains a bound value.
    EXECUTE pg_catalog.format(
        'INSERT INTO %I.scheduler_audit_reporting_deliveries (audit_id) VALUES ($1) ON CONFLICT (audit_id) DO NOTHING',
        TG_TABLE_SCHEMA)
    USING NEW.audit_id;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS scheduler_audit_capture_reporting ON scheduler_audit;
CREATE TRIGGER scheduler_audit_capture_reporting
    AFTER INSERT ON scheduler_audit
    FOR EACH ROW EXECUTE FUNCTION scheduler_capture_audit_reporting();
