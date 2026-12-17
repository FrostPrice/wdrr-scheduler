SELECT statement_timestamp() AS observed_at,
       q.effective_user, q.display_alias, q.ring_position, q.weight, q.deficit, q.visit_funded,
       q.pending_count, q.held, j.job_id AS head_job_id,
       j.user_sequence AS head_sequence, j.cost AS head_cost, j.state AS head_state,
       j.ready_at AS head_ready_at, j.expires_at AS head_expires_at
FROM scheduler_partitions p
LEFT JOIN LATERAL (
    -- Each arm is bounded before the merge, even for a generic prepared plan.
    (SELECT effective_user, display_alias, ring_position, weight, deficit, visit_funded,
           pending_count, held, head_sequence
    FROM scheduler_user_queues
    WHERE namespace = p.namespace AND tenant = p.tenant AND provider = p.provider
      AND pending_count > 0 AND ring_position > $4
      AND $6::text IS NULL
    ORDER BY ring_position LIMIT $5)
    UNION ALL
    (SELECT effective_user, display_alias, ring_position, weight, deficit, visit_funded,
           pending_count, held, head_sequence
    FROM scheduler_user_queues
    WHERE namespace = p.namespace AND tenant = p.tenant AND provider = p.provider
      AND pending_count > 0 AND ring_position > $4
      AND display_alias = $6
    ORDER BY ring_position LIMIT $5)
    UNION ALL
    (SELECT effective_user, display_alias, ring_position, weight, deficit, visit_funded,
           pending_count, held, head_sequence
    FROM scheduler_user_queues
    WHERE namespace = p.namespace AND tenant = p.tenant AND provider = p.provider
      AND pending_count > 0 AND ring_position > $4
      AND effective_user = $6 AND display_alias IS DISTINCT FROM $6)
    ORDER BY ring_position LIMIT $5
) q ON true
LEFT JOIN LATERAL (
    SELECT job_id, user_sequence, cost, state, ready_at, expires_at
    FROM scheduler_jobs
    WHERE namespace = p.namespace AND tenant = p.tenant AND provider = p.provider
      AND effective_user = q.effective_user AND user_sequence = q.head_sequence
    LIMIT 1
) j ON true
WHERE p.namespace = $1 AND p.tenant = $2 AND p.provider = $3
ORDER BY q.ring_position
