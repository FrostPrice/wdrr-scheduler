-- Run with psql -X -v ON_ERROR_STOP=1 -f query_plans.sql against a disposable database.
-- The transaction rolls back the schema and all synthetic rows.
BEGIN;
\ir ../migrations/202609250001_create_scheduler_schema.sql
\ir ../migrations/20260928143045_allow_global_audit_scope.sql
\ir ../migrations/20260929104010_scope_ring_position_uniqueness.sql

INSERT INTO scheduler_partitions (
    namespace, tenant, provider, default_weight, user_rate_scope,
    user_start_interval_us, base_quantum, max_weight, max_job_cost,
    max_deficit, max_inline_payload_bytes, max_pending, max_user_pending,
    pending_count, provider_start_interval_us, max_in_flight, max_unstarted
)
SELECT 'synthetic', 'tenant', profile, 1, 'provider', 1000000, 1, 1, 1,
       1, 1024, 20000, 1, active_count, 1000000, 1, 1
FROM (VALUES ('sparse', 100), ('dense', 10000)) AS profiles(profile, active_count);

-- Both profiles contain 10,000 users. Sparse has 100 active queues; dense has 10,000.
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
       ''::bytea, clock_timestamp() + interval '1 day'
FROM scheduler_user_queues WHERE pending_count > 0;

ANALYZE scheduler_partitions;
ANALYZE scheduler_user_queues;
ANALYZE scheduler_jobs;

\echo 'Implemented admission: sparse idempotency lookup'
EXPLAIN (ANALYZE, BUFFERS)
SELECT namespace, tenant, provider, effective_user, original_user,
       application_reference, cost, payload_kind, payload_version, payload_bytes,
       payload_reference, expires_at
FROM scheduler_jobs WHERE job_id = 'job-sparse-user-00100';

\echo 'Implemented admission: dense idempotency lookup'
EXPLAIN (ANALYZE, BUFFERS)
SELECT namespace, tenant, provider, effective_user, original_user,
       application_reference, cost, payload_kind, payload_version, payload_bytes,
       payload_reference, expires_at
FROM scheduler_jobs WHERE job_id = 'job-dense-user-00050';

\echo 'Implemented admission: sparse queue lock'
EXPLAIN (ANALYZE, BUFFERS)
SELECT next_sequence, pending_count, head_sequence FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
AND effective_user = 'user-00100' FOR UPDATE;

\echo 'Implemented admission: dense queue lock'
EXPLAIN (ANALYZE, BUFFERS)
SELECT next_sequence, pending_count, head_sequence FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense'
AND effective_user = 'user-00050' FOR UPDATE;

\echo 'Implemented inspection: sparse queue head'
EXPLAIN (ANALYZE, BUFFERS)
SELECT q.ring_position, q.weight, q.deficit, q.visit_funded,
       q.pending_count, q.held, j.job_id AS head_job_id,
       j.user_sequence AS head_sequence, j.cost AS head_cost,
       j.state AS head_state, j.ready_at AS head_ready_at,
       j.expires_at AS head_expires_at
FROM scheduler_user_queues q LEFT JOIN scheduler_jobs j
ON j.namespace = q.namespace AND j.tenant = q.tenant
AND j.provider = q.provider AND j.effective_user = q.effective_user
AND j.user_sequence = q.head_sequence
WHERE q.namespace = 'synthetic' AND q.tenant = 'tenant'
AND q.provider = 'sparse' AND q.effective_user = 'user-00100';

\echo 'Implemented inspection: dense queue head'
EXPLAIN (ANALYZE, BUFFERS)
SELECT q.ring_position, q.weight, q.deficit, q.visit_funded,
       q.pending_count, q.held, j.job_id AS head_job_id,
       j.user_sequence AS head_sequence, j.cost AS head_cost,
       j.state AS head_state, j.ready_at AS head_ready_at,
       j.expires_at AS head_expires_at
FROM scheduler_user_queues q LEFT JOIN scheduler_jobs j
ON j.namespace = q.namespace AND j.tenant = q.tenant
AND j.provider = q.provider AND j.effective_user = q.effective_user
AND j.user_sequence = q.head_sequence
WHERE q.namespace = 'synthetic' AND q.tenant = 'tenant'
AND q.provider = 'dense' AND q.effective_user = 'user-00050';

-- The preparation adapter uses >= for its current cursor and > to advance.
-- Cursors land midway through each profile's ring positions.
\echo 'Implemented ring preparation: sparse active queues at or after cursor'
EXPLAIN (ANALYZE, BUFFERS)
SELECT ring_position, effective_user
FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
AND pending_count > 0 AND NOT held AND ring_position >= 5000 AND ring_position <= 10000
ORDER BY ring_position LIMIT 1;

\echo 'Implemented ring preparation: dense active queues at or after cursor'
EXPLAIN (ANALYZE, BUFFERS)
SELECT ring_position, effective_user
FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense'
AND pending_count > 0 AND NOT held AND ring_position >= 15000 AND ring_position <= 20000
ORDER BY ring_position LIMIT 1;

\echo 'Implemented ring advance: sparse active queues after cursor'
EXPLAIN (ANALYZE, BUFFERS)
SELECT ring_position, effective_user
FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
AND pending_count > 0 AND NOT held AND ring_position > 5000 AND ring_position <= 10000
ORDER BY ring_position LIMIT 1;

\echo 'Implemented ring advance: dense active queues after cursor'
EXPLAIN (ANALYZE, BUFFERS)
SELECT ring_position, effective_user
FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense'
AND pending_count > 0 AND NOT held AND ring_position > 15000 AND ring_position <= 20000
ORDER BY ring_position LIMIT 1;

\echo 'Turn wrap: first row and inclusive tail'
EXPLAIN (ANALYZE, BUFFERS)
SELECT ring_position, effective_user,
    (SELECT ring_position FROM scheduler_user_queues
     WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
     AND pending_count > 0 AND NOT held ORDER BY ring_position DESC LIMIT 1) AS turn_end
FROM scheduler_user_queues
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'sparse'
AND pending_count > 0 AND NOT held ORDER BY ring_position LIMIT 1;

ROLLBACK;
