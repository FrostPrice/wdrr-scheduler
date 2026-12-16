-- New and backfilled intents join the same queue when captured. A retry
-- rejoins at its lease expiry, behind work already eligible at that time.
ALTER TABLE scheduler_audit_reporting_deliveries
    ADD COLUMN IF NOT EXISTS enqueued_at timestamptz NOT NULL DEFAULT statement_timestamp();

CREATE INDEX IF NOT EXISTS scheduler_audit_reporting_eligible
    ON scheduler_audit_reporting_deliveries (COALESCE(lease_expires_at, enqueued_at), audit_id)
    WHERE published_at IS NULL AND generation < 9223372036854775807;
