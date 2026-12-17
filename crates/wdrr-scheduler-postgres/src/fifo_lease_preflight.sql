-- Run with claims quiesced. This is an upgrade check, never a lease release.
DO $preflight$
DECLARE
    target_schema name := current_schema();
    relation_name text;
    created_by bigint;
    jobs regclass;
    lease_index oid;
    has_history boolean := false;
    enqueue_recorded boolean := false;
    enqueue_valid boolean;
    index_recorded boolean := false;
    marker_recorded boolean := false;
    marker_valid boolean;
    check_valid boolean;
BEGIN
    -- SQLx and the migration files use unqualified names. A missing local
    -- table must not borrow another installation's rows or migration history.
    IF target_schema IS NULL THEN
        RAISE EXCEPTION 'no current schema for scheduler migrations'
            USING ERRCODE = 'check_violation';
    END IF;
    -- Check ledger visibility first. On fresh or partial installations SQLx
    -- can still create tables whose creating migration has not succeeded.
    FOR relation_name, created_by IN VALUES
        ('_sqlx_migrations', NULL),
        ('scheduler_capacity', 202609250001),
        ('scheduler_partitions', 202609250001),
        ('scheduler_user_rates', 202609250001),
        ('scheduler_user_queues', 202609250001),
        ('scheduler_jobs', 202609250001),
        ('scheduler_outbox', 202609250001),
        ('scheduler_audit', 202609250001),
        ('scheduler_audit_reporting_state', 20261207163821),
        ('scheduler_audit_reporting_deliveries', 20261207163821)
    LOOP
        IF to_regclass(relation_name) IS DISTINCT FROM
           to_regclass(format('%I.%I', target_schema, relation_name)) THEN
            RAISE EXCEPTION '% resolves outside the current migration schema', relation_name
                USING ERRCODE = 'check_violation',
                      HINT = 'Select the scheduler schema explicitly and check for missing or shadowed tables.';
        END IF;
        IF to_regclass(relation_name) IS NULL AND to_regclass('_sqlx_migrations') IS NOT NULL THEN
            IF EXISTS (SELECT FROM _sqlx_migrations WHERE success AND version = created_by) THEN
                RAISE EXCEPTION 'missing % table after recorded migrations', relation_name
                    USING ERRCODE = 'check_violation',
                          HINT = 'Restore the missing table before running the scheduler.';
            END IF;
        END IF;
    END LOOP;
    jobs := to_regclass(format('%I.scheduler_jobs', target_schema));

    -- CREATE INDEX IF NOT EXISTS only checks the name in the table's
    -- schema. Neither a namesake nor a failed concurrent build fences claims.
    SELECT c.oid INTO lease_index
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = target_schema AND c.relname = 'scheduler_jobs_one_lease_per_fifo';

    IF lease_index IS NOT NULL AND NOT EXISTS (
        SELECT FROM pg_index i
        WHERE i.indexrelid = lease_index AND i.indrelid = jobs
          AND i.indisvalid AND i.indisready AND i.indislive
          AND i.indisunique AND i.indimmediate
          AND i.indnkeyatts = 4 AND i.indexprs IS NULL
          AND ARRAY(
              SELECT a.attname
              FROM unnest(i.indkey, i.indclass, i.indcollation)
                   WITH ORDINALITY AS k(attnum, opclass, coll, pos)
              JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
              JOIN pg_opclass op ON op.oid = k.opclass
              WHERE k.pos <= i.indnkeyatts AND k.coll = a.attcollation AND op.opcdefault
              ORDER BY k.pos
          ) = ARRAY['namespace', 'tenant', 'provider', 'effective_user']::name[]
          AND pg_get_expr(i.indpred, i.indrelid) = format('(%I = %L::%s)', 'state', 'leased', 'text'::regtype)
    ) THEN
        RAISE EXCEPTION 'incompatible scheduler_jobs_one_lease_per_fifo index'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    -- An empty SQLx ledger can precede the first DDL on a fresh database.
    IF to_regclass('_sqlx_migrations') IS NOT NULL THEN
        SELECT count(*) > 0,
               count(*) FILTER (WHERE version = 20261216173000) > 0,
               count(*) FILTER (WHERE version = 20261216182700) > 0,
               count(*) FILTER (WHERE version = 20261216202653) > 0
        INTO has_history, enqueue_recorded, index_recorded, marker_recorded
        FROM _sqlx_migrations WHERE success;
    END IF;
    IF jobs IS NULL AND has_history THEN
        RAISE EXCEPTION 'missing scheduler_jobs table after recorded migrations'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    -- A NULL enqueue time can hide a delivery from discovery indefinitely.
    -- Allow absence only while the original ADD COLUMN is still pending.
    SELECT a.atttypid = 'timestamptz'::regtype AND a.atttypmod IN (-1, 6)
           AND a.attnotnull AND a.attgenerated = ''
           AND pg_function_is_visible('pg_catalog.statement_timestamp()'::regprocedure)
           AND pg_get_expr(d.adbin, d.adrelid) IS NOT DISTINCT FROM format('%I()', 'statement_timestamp')
    INTO enqueue_valid
    FROM pg_attribute a
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = to_regclass('scheduler_audit_reporting_deliveries')
      AND a.attname = 'enqueued_at' AND NOT a.attisdropped;
    IF enqueue_valid IS FALSE OR (enqueue_recorded AND enqueue_valid IS NULL) THEN
        RAISE EXCEPTION 'missing or incompatible scheduler_audit_reporting_deliveries.enqueued_at'
            USING ERRCODE = 'check_violation',
                  HINT = 'Check the column and preserve receipts. See migrations/README.md.';
    END IF;

    IF jobs IS NULL THEN
        RETURN;
    END IF;

    -- The original marker DDL uses IF NOT EXISTS for the column and
    -- tests only the constraint name. Verify both before letting it skip
    -- work, and after SQLx has recorded it and would skip the entire file.
    -- NULL means absent, false means present but incompatible.
    SELECT a.atttypid = 'boolean'::regtype AND a.attnotnull AND a.attgenerated = ''
          AND pg_get_expr(d.adbin, d.adrelid) IS NOT DISTINCT FROM 'false'
    INTO marker_valid
    FROM pg_attribute a
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = jobs AND a.attname = 'handoff_displaced' AND NOT a.attisdropped;

    SELECT c.contype = 'c' AND c.convalidated AND NOT c.connoinherit
          AND pg_get_expr(c.conbin, c.conrelid) IS NOT DISTINCT FROM format(
              '((NOT %I) OR ((%I = %L::%s) AND (%I IS NULL)))',
              'handoff_displaced', 'state', 'leased', 'text'::regtype, 'attempt_started_at'
          )
    INTO check_valid
    FROM pg_constraint c
    WHERE c.conrelid = jobs AND c.conname = 'scheduler_jobs_displaced_handoff_check';

    IF marker_valid IS FALSE OR check_valid IS FALSE
       OR (marker_recorded AND (marker_valid IS NULL OR check_valid IS NULL)) THEN
        RAISE EXCEPTION 'missing or incompatible scheduler_jobs_displaced_handoff_check or handoff_displaced column'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    -- Match queue::lease::position even when the unique index already
    -- exists. The first two active rows distinguish a singleton from a
    -- longer FIFO. A lease outside that sample proves one more active job.
    IF EXISTS (
        SELECT FROM scheduler_jobs leased
        JOIN scheduler_user_queues q USING (namespace, tenant, provider, effective_user)
        CROSS JOIN LATERAL (
            SELECT min(user_sequence) AS head, count(*) AS sampled,
                   1 + count(*) FILTER (WHERE user_sequence <> leased.user_sequence) AS minimum_pending
            FROM (
                SELECT j.user_sequence FROM scheduler_jobs j
                WHERE j.namespace = leased.namespace AND j.tenant = leased.tenant
                  AND j.provider = leased.provider AND j.effective_user = leased.effective_user
                  AND j.state IN ('pending', 'leased', 'retry_wait')
                ORDER BY j.user_sequence LIMIT 2
            ) active
        ) fifo
        WHERE leased.state = 'leased'
          AND (q.head_sequence IS DISTINCT FROM fifo.head
               OR q.pending_count < fifo.minimum_pending
               OR (fifo.sampled = 1 AND q.pending_count <> 1))
    ) THEN
        RAISE EXCEPTION 'leased FIFO has inconsistent head or pending count and requires bounded queue repair before recovery'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    IF lease_index IS NULL AND EXISTS (
        SELECT 1 FROM scheduler_jobs
        WHERE state = 'leased'
        GROUP BY namespace, tenant, provider, effective_user
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'duplicate FIFO leases must drain through fenced recovery before migration 20261216182700'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    -- SQLx will skip a migration it has already recorded.
    IF lease_index IS NULL AND index_recorded THEN
        RAISE EXCEPTION 'missing scheduler_jobs_one_lease_per_fifo after migration 20261216182700'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;
END
$preflight$;
