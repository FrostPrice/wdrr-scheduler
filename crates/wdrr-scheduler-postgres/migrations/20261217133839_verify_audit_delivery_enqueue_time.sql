-- The original ADD COLUMN IF NOT EXISTS could leave an incompatible
-- column behind. Check the installed definition on direct upgrades too.
-- Changing timestamps or receipts requires an operator-reviewed repair.
DO $verify$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_attribute a
        JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE a.attrelid = to_regclass(format('%I.scheduler_audit_reporting_deliveries', current_schema()))
          AND a.attname = 'enqueued_at' AND NOT a.attisdropped
          AND a.atttypid = 'timestamptz'::regtype AND a.atttypmod IN (-1, 6)
          AND a.attnotnull AND a.attgenerated = ''
          AND pg_function_is_visible('pg_catalog.statement_timestamp()'::regprocedure)
          AND pg_get_expr(d.adbin, d.adrelid) = format('%I()', 'statement_timestamp')
    ) THEN
        RAISE EXCEPTION 'missing or incompatible scheduler_audit_reporting_deliveries.enqueued_at'
            USING ERRCODE = 'check_violation',
                  HINT = 'Check the column and preserve receipts. See migrations/README.md.';
    END IF;
END
$verify$;
