SELECT q.effective_user, q.display_alias, q.ring_position, q.weight, q.deficit, q.visit_funded, q.pending_count, q.held,
       j.job_id AS head_job_id, j.user_sequence AS head_sequence, j.cost AS head_cost,
       j.state AS head_state, j.ready_at AS head_ready_at, j.expires_at AS head_expires_at,
       j.cancellation_requested, outstanding.leased IS TRUE AS fifo_leased, p.mode, p.user_rate_scope, p.provider_next_slot_at,
       p.provider_start_interval_us, p.user_start_interval_us, p.in_flight, p.max_in_flight,
       p.unstarted, p.max_unstarted, p.base_quantum, p.max_weight, p.max_job_cost, p.max_deficit,
       r.next_allowed_at AS user_next_allowed_at, r.start_interval_us AS stored_user_interval_us,
       r.policy_version AS user_policy_version, statement_timestamp() AS observed_at
FROM scheduler_partitions p LEFT JOIN LATERAL (
SELECT * FROM scheduler_user_queues
WHERE namespace=p.namespace AND tenant=p.tenant AND provider=p.provider AND pending_count>0
ORDER BY ring_position LIMIT $4
) q ON true
LEFT JOIN LATERAL (SELECT job_id, user_sequence, cost, state, ready_at, expires_at,
       cancellation_requested FROM scheduler_jobs
       WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider
       AND effective_user = q.effective_user AND user_sequence = q.head_sequence
       LIMIT 1) j ON true
       LEFT JOIN LATERAL (
           SELECT true AS leased FROM scheduler_jobs
           WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider
           AND effective_user = q.effective_user AND state = 'leased'
           LIMIT 1
       ) outstanding ON true
LEFT JOIN LATERAL (
    SELECT next_allowed_at, start_interval_us, policy_version
    FROM scheduler_user_rates
    WHERE scope = p.user_rate_scope AND namespace = p.namespace
      AND tenant = CASE WHEN p.user_rate_scope = 'namespace' THEN '' ELSE p.tenant END
      AND provider = CASE WHEN p.user_rate_scope = 'provider' THEN p.provider ELSE '' END
      AND effective_user = q.effective_user
    LIMIT 1
) r ON true
WHERE p.namespace = $1 AND p.tenant = $2 AND p.provider = $3 ORDER BY q.ring_position
