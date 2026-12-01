SELECT j.job_id AS scoped_job_id, d.*, statement_timestamp() AS observed_at
FROM scheduler_jobs j
LEFT JOIN LATERAL (
    SELECT delivery_id, job_id, transition_version, event_type, payload_version,
           octet_length(body)::bigint AS body_size, created_at, published_at,
           claim_generation, claim_expires_at
    FROM scheduler_outbox
    WHERE job_id = j.job_id AND transition_version > $6
    ORDER BY transition_version LIMIT $7
) d ON true
WHERE j.job_id = $1 AND j.namespace = $2 AND j.tenant = $3
  AND j.provider = $4 AND j.effective_user = $5
ORDER BY d.transition_version
