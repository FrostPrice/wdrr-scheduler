ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS effective_user text
    CHECK (effective_user IS NULL OR octet_length(effective_user) BETWEEN 1 AND 255);
