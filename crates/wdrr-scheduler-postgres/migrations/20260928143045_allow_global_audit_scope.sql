ALTER TABLE scheduler_audit
    ADD COLUMN IF NOT EXISTS scope text NOT NULL DEFAULT 'partition',
    ALTER COLUMN namespace DROP NOT NULL,
    ALTER COLUMN tenant DROP NOT NULL,
    ALTER COLUMN provider DROP NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_audit'::regclass
          AND conname = 'scheduler_audit_scope_check'
    ) THEN
        ALTER TABLE scheduler_audit
            ADD CONSTRAINT scheduler_audit_scope_check CHECK (
                (scope = 'partition' AND namespace IS NOT NULL
                    AND tenant IS NOT NULL AND provider IS NOT NULL)
                OR (scope = 'global' AND namespace IS NULL
                    AND tenant IS NULL AND provider IS NULL)
            );
    END IF;
END $$;
