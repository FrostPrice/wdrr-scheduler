SELECT terminal_at AS since, job_id AS id FROM scheduler_jobs
WHERE state IN ('succeeded','failed','expired','cancelled')
  AND payload_scrubbed_at IS NULL
  AND terminal_at <= $1 - $2::bigint * interval '1 microsecond'
  AND (terminal_at,job_id) > (COALESCE($3::timestamptz,'-infinity'::timestamptz),COALESCE($4::text,''))
ORDER BY terminal_at,job_id LIMIT $5
