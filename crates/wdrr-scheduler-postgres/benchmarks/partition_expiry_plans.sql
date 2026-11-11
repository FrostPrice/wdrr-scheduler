-- Run with psql -X -v ON_ERROR_STOP=1 -f partition_expiry_plans.sql against a disposable database.
-- The transaction rolls back the schema and all synthetic rows.
BEGIN;
\ir ../migrations/202609250001_create_scheduler_schema.sql
\ir ../migrations/20261111000100_index_partition_due_jobs.sql

INSERT INTO scheduler_partitions (
    namespace, tenant, provider, default_weight, user_rate_scope,
    user_start_interval_us, base_quantum, max_weight, max_job_cost,
    max_deficit, max_inline_payload_bytes, max_pending, max_user_pending,
    pending_count, provider_start_interval_us, max_in_flight, max_unstarted
)
SELECT 'synthetic', 'tenant', profile, 1, 'provider', 1000000, 1, 1, 1,
       1, 1024, 20000, 1, active_count, 1000000, 1, 1
FROM (VALUES ('sparse', 100), ('dense', 10000)) AS profiles(profile, active_count);

-- Both profiles contain 10,000 users. Sparse has 100 active queues and one due
-- job; dense has 10,000 active queues, all due.
INSERT INTO scheduler_user_queues (
    namespace, tenant, provider, effective_user, next_sequence,
    head_sequence, weight, pending_count
)
SELECT 'synthetic', 'tenant', profile, 'user-' || lpad(n::text, 5, '0'),
       CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 2 ELSE 1 END,
       CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 1 ELSE NULL END,
       1, CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 1 ELSE 0 END
FROM (VALUES ('sparse'), ('dense')) AS profiles(profile)
CROSS JOIN generate_series(1, 10000) AS users(n);

INSERT INTO scheduler_jobs (
    job_id, namespace, tenant, provider, effective_user, user_sequence,
    application_reference, cost, payload_kind, payload_version,
    payload_bytes, expires_at
)
SELECT 'job-' || provider || '-' || effective_user, namespace, tenant,
       provider, effective_user, 1, 'synthetic', 1, 'inline', 1,
       ''::bytea, CASE WHEN provider = 'dense' OR effective_user = 'user-10000'
       THEN clock_timestamp() - interval '1 day'
       ELSE clock_timestamp() + interval '1 day' END
FROM scheduler_user_queues WHERE pending_count > 0;

ANALYZE scheduler_partitions;
ANALYZE scheduler_user_queues;
ANALYZE scheduler_jobs;


SELECT version();

\echo 'Partition expiry: sparse'
EXPLAIN (ANALYZE, BUFFERS)
SELECT effective_user, job_id FROM scheduler_jobs
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
AND state IN ('pending', 'retry_wait') AND expires_at <= statement_timestamp()
ORDER BY expires_at, job_id LIMIT 10;

\echo 'Partition expiry: dense'
EXPLAIN (ANALYZE, BUFFERS)
SELECT effective_user, job_id FROM scheduler_jobs
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense'
AND state IN ('pending', 'retry_wait') AND expires_at <= statement_timestamp()
ORDER BY expires_at, job_id LIMIT 10;

ROLLBACK;
