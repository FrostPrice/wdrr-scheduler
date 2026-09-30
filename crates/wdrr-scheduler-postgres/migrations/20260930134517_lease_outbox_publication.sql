ALTER TABLE scheduler_outbox
    ADD COLUMN IF NOT EXISTS claim_generation bigint NOT NULL DEFAULT 0
        CHECK (claim_generation >= 0),
    ADD COLUMN IF NOT EXISTS claim_expires_at timestamptz;
