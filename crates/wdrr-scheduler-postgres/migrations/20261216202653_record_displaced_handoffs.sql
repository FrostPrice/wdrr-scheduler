-- Displacement belongs to the current unstarted lease, even if the job
-- returns to the head before decline or handoff recovery.
ALTER TABLE scheduler_jobs
    ADD COLUMN IF NOT EXISTS handoff_displaced boolean NOT NULL DEFAULT false;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_constraint
        WHERE conrelid = 'scheduler_jobs'::regclass
          AND conname = 'scheduler_jobs_displaced_handoff_check'
    ) THEN
        -- Older handoffs can still be behind an earlier active job or have
        -- returned to the head after a repair recorded during this claim.
        UPDATE scheduler_jobs j SET handoff_displaced = true
        WHERE j.state = 'leased' AND j.attempt_started_at IS NULL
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

        ALTER TABLE scheduler_jobs ADD CONSTRAINT scheduler_jobs_displaced_handoff_check
            CHECK (NOT handoff_displaced OR (state = 'leased' AND attempt_started_at IS NULL));
    END IF;
END
$$;
