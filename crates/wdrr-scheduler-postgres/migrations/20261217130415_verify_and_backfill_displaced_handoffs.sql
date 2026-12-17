-- Migration 20261216202653 could skip its backfill on a constraint name
-- collision. Verify the installed schema even on direct SQL replay, then
-- cover unmarked handoffs regardless of how the constraint was installed.
DO $verify$
BEGIN
    LOCK TABLE scheduler_jobs IN SHARE ROW EXCLUSIVE MODE;
    IF NOT EXISTS (
        SELECT FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attname = 'handoff_displaced'
        JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE c.conrelid = 'scheduler_jobs'::regclass
          AND c.conname = 'scheduler_jobs_displaced_handoff_check'
          AND a.atttypid = 'boolean'::regtype AND a.attnotnull AND a.attgenerated = ''
          AND pg_get_expr(d.adbin, d.adrelid) = 'false'
          AND c.contype = 'c' AND c.convalidated AND NOT c.connoinherit
          AND pg_get_expr(c.conbin, c.conrelid) = format(
              '((NOT %I) OR ((%I = %L::%s) AND (%I IS NULL)))',
              'handoff_displaced', 'state', 'leased', 'text'::regtype, 'attempt_started_at'
          )
    ) THEN
        RAISE EXCEPTION 'missing or incompatible scheduler_jobs_displaced_handoff_check or handoff_displaced column'
            USING ERRCODE = 'check_violation',
                  HINT = 'Keep dispatch stopped and follow docs/operations/recover-workers.md.';
    END IF;

    UPDATE scheduler_jobs j SET handoff_displaced = true
    WHERE NOT j.handoff_displaced AND j.state = 'leased' AND j.attempt_started_at IS NULL
      AND (EXISTS (
          SELECT FROM scheduler_jobs earlier
          WHERE earlier.namespace = j.namespace AND earlier.tenant = j.tenant
            AND earlier.provider = j.provider AND earlier.effective_user = j.effective_user
            AND earlier.state IN ('pending', 'leased', 'retry_wait')
            AND earlier.user_sequence < j.user_sequence
      ) OR EXISTS (
          SELECT FROM scheduler_audit a
          WHERE a.namespace = j.namespace AND a.tenant = j.tenant
            AND a.provider = j.provider AND a.effective_user = j.effective_user
            AND a.created_at >= j.claimed_at
            AND ((a.action = 'queue-head-repaired' AND a.corrected_head_sequence < j.user_sequence)
              OR (a.action = 'queue-state-repaired' AND a.corrected_queue_head < j.user_sequence
                  AND a.previous_queue_head IS DISTINCT FROM a.corrected_queue_head))
      ));
END
$verify$;
