-- Keep creation-ordered inspection independent of retry eligibility.
CREATE INDEX IF NOT EXISTS scheduler_outbox_eligibility
    ON scheduler_outbox (COALESCE(claim_expires_at, created_at), delivery_id)
    WHERE published_at IS NULL AND claim_generation < 9223372036854775807;
