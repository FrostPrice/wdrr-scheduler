SELECT j.job_id, j.namespace, j.tenant, j.provider, j.effective_user,
       j.user_sequence, j.cost, j.state, j.admitted_at, j.ready_at, j.expires_at,
       j.previous_attempts, j.transition_version, j.cancellation_requested,
       j.lease_owner, j.lease_expires_at, j.handoff_expires_at,
       j.max_lease_expires_at, j.attempt_started_at,
       EXISTS (SELECT 1 FROM scheduler_user_queues q
               WHERE q.namespace = j.namespace AND q.tenant = j.tenant
                 AND q.provider = j.provider AND q.effective_user = j.effective_user
                 AND q.head_sequence = j.user_sequence) AS is_queue_head
FROM scheduler_jobs j WHERE j.job_id = $1
