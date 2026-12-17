-- Run with claims quiesced. This is an upgrade check, never a lease release.
DO $preflight$
DECLARE
    jobs regclass := to_regclass('scheduler_jobs');
    lease_index oid;
BEGIN
    -- CREATE INDEX IF NOT EXISTS only checks the name in the table's
    -- schema. Neither a namesake nor a failed concurrent build fences claims.
    SELECT c.oid INTO lease_index
    FROM pg_class c
    WHERE c.relnamespace = COALESCE(
        (SELECT relnamespace FROM pg_class WHERE oid = jobs),
        (SELECT oid FROM pg_namespace WHERE nspname = current_schema())
    ) AND c.relname = 'scheduler_jobs_one_lease_per_fifo';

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

    IF jobs IS NULL THEN
        -- SQLx can create an empty ledger before the first DDL runs. Any
        -- successful migration in this dedicated database requires jobs.
        IF to_regclass('_sqlx_migrations') IS NOT NULL THEN
            IF EXISTS (SELECT FROM _sqlx_migrations WHERE success) THEN
                RAISE EXCEPTION 'missing scheduler_jobs table after recorded migrations'
                    USING ERRCODE = 'check_violation',
                          HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
            END IF;
        END IF;
        RETURN;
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
    IF lease_index IS NULL AND to_regclass('_sqlx_migrations') IS NOT NULL THEN
        IF EXISTS (SELECT FROM _sqlx_migrations WHERE version = 20261216182700 AND success) THEN
            RAISE EXCEPTION 'missing scheduler_jobs_one_lease_per_fifo after migration 20261216182700'
                USING ERRCODE = 'check_violation',
                      HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
        END IF;
    END IF;
END
$preflight$;
