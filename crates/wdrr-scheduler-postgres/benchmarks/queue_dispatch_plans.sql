-- Run with psql -X -v ON_ERROR_STOP=1 -f queue_dispatch_plans.sql against a disposable database.
-- The transaction rolls back the schema and all synthetic rows.
BEGIN;
\ir ../migrations/202609250001_create_scheduler_schema.sql
\ir ../migrations/20260928143045_allow_global_audit_scope.sql
\ir ../migrations/20260929104010_scope_ring_position_uniqueness.sql
\ir ../migrations/20260929112000_record_claim_handoff.sql
\ir ../migrations/20260929142700_record_attempt_start.sql
\ir ../migrations/20260930114240_record_max_lease_deadline.sql
\ir ../migrations/20260930134517_lease_outbox_publication.sql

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



INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us)
SELECT 'provider', namespace, tenant, provider, effective_user, 1000000
FROM scheduler_user_queues WHERE pending_count > 0;
INSERT INTO scheduler_user_rates (scope, namespace, tenant, provider, effective_user, start_interval_us)
VALUES ('tenant', 'synthetic', 'tenant', '', 'user-00050', 1000000),
       ('namespace', 'synthetic', '', '', 'user-00050', 1000000);
ANALYZE scheduler_user_rates;
SELECT version();


-- A deep terminal history for the target FIFO must not become a head scan.
UPDATE scheduler_user_queues SET next_sequence = 1002, head_sequence = 1001
WHERE provider = 'dense' AND effective_user = 'user-00050';
UPDATE scheduler_jobs SET user_sequence = 1001 WHERE job_id = 'job-dense-user-00050';
INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user,
    user_sequence, application_reference, cost, payload_kind, payload_version,
    payload_bytes, state, expires_at)
SELECT 'history-' || n, 'synthetic', 'tenant', 'dense', 'user-00050', n,
    'synthetic', 1, 'inline', 1, ''::bytea, 'succeeded', statement_timestamp()
FROM generate_series(1, 1000) AS history(n);
ANALYZE scheduler_jobs;
ANALYZE scheduler_user_queues;

UPDATE scheduler_partitions SET user_rate_scope = 'provider' WHERE provider = 'dense';
ANALYZE scheduler_partitions;
\echo 'Queue dispatch: provider scope'
EXPLAIN (ANALYZE, BUFFERS)
SELECT q.ring_position, q.weight, q.deficit, q.visit_funded, q.pending_count, q.held,
j.job_id AS head_job_id, j.user_sequence AS head_sequence, j.cost AS head_cost,
j.state AS head_state, j.ready_at AS head_ready_at, j.expires_at AS head_expires_at,
j.cancellation_requested, p.mode, p.user_rate_scope, p.provider_next_slot_at,
p.provider_start_interval_us, p.user_start_interval_us, p.in_flight, p.max_in_flight,
p.unstarted, p.max_unstarted, p.base_quantum, p.max_weight, p.max_job_cost, p.max_deficit,
r.next_allowed_at AS user_next_allowed_at, r.start_interval_us AS stored_user_interval_us,
r.policy_version AS user_policy_version, statement_timestamp() AS observed_at
FROM scheduler_user_queues q JOIN scheduler_partitions p
ON p.namespace = q.namespace AND p.tenant = q.tenant AND p.provider = q.provider
LEFT JOIN LATERAL (SELECT job_id, user_sequence, cost, state, ready_at, expires_at,
cancellation_requested FROM scheduler_jobs
WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider
AND effective_user = q.effective_user AND user_sequence = q.head_sequence
LIMIT 1) j ON true
LEFT JOIN scheduler_user_rates r ON r.scope = p.user_rate_scope AND r.namespace = p.namespace
AND r.tenant = CASE WHEN p.user_rate_scope = 'namespace' THEN '' ELSE p.tenant END
AND r.provider = CASE WHEN p.user_rate_scope = 'provider' THEN p.provider ELSE '' END
AND r.effective_user = q.effective_user
WHERE q.namespace = 'synthetic' AND q.tenant = 'tenant' AND q.provider = 'dense' AND q.effective_user = 'user-00050';

UPDATE scheduler_partitions SET user_rate_scope = 'tenant' WHERE provider = 'dense';
ANALYZE scheduler_partitions;
\echo 'Queue dispatch: tenant scope'
EXPLAIN (ANALYZE, BUFFERS)
SELECT q.ring_position, q.weight, q.deficit, q.visit_funded, q.pending_count, q.held,
j.job_id AS head_job_id, j.user_sequence AS head_sequence, j.cost AS head_cost,
j.state AS head_state, j.ready_at AS head_ready_at, j.expires_at AS head_expires_at,
j.cancellation_requested, p.mode, p.user_rate_scope, p.provider_next_slot_at,
p.provider_start_interval_us, p.user_start_interval_us, p.in_flight, p.max_in_flight,
p.unstarted, p.max_unstarted, p.base_quantum, p.max_weight, p.max_job_cost, p.max_deficit,
r.next_allowed_at AS user_next_allowed_at, r.start_interval_us AS stored_user_interval_us,
r.policy_version AS user_policy_version, statement_timestamp() AS observed_at
FROM scheduler_user_queues q JOIN scheduler_partitions p
ON p.namespace = q.namespace AND p.tenant = q.tenant AND p.provider = q.provider
LEFT JOIN LATERAL (SELECT job_id, user_sequence, cost, state, ready_at, expires_at,
cancellation_requested FROM scheduler_jobs
WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider
AND effective_user = q.effective_user AND user_sequence = q.head_sequence
LIMIT 1) j ON true
LEFT JOIN scheduler_user_rates r ON r.scope = p.user_rate_scope AND r.namespace = p.namespace
AND r.tenant = CASE WHEN p.user_rate_scope = 'namespace' THEN '' ELSE p.tenant END
AND r.provider = CASE WHEN p.user_rate_scope = 'provider' THEN p.provider ELSE '' END
AND r.effective_user = q.effective_user
WHERE q.namespace = 'synthetic' AND q.tenant = 'tenant' AND q.provider = 'dense' AND q.effective_user = 'user-00050';

UPDATE scheduler_partitions SET user_rate_scope = 'namespace' WHERE provider = 'dense';
ANALYZE scheduler_partitions;
\echo 'Queue dispatch: namespace scope'
EXPLAIN (ANALYZE, BUFFERS)
SELECT q.ring_position, q.weight, q.deficit, q.visit_funded, q.pending_count, q.held,
j.job_id AS head_job_id, j.user_sequence AS head_sequence, j.cost AS head_cost,
j.state AS head_state, j.ready_at AS head_ready_at, j.expires_at AS head_expires_at,
j.cancellation_requested, p.mode, p.user_rate_scope, p.provider_next_slot_at,
p.provider_start_interval_us, p.user_start_interval_us, p.in_flight, p.max_in_flight,
p.unstarted, p.max_unstarted, p.base_quantum, p.max_weight, p.max_job_cost, p.max_deficit,
r.next_allowed_at AS user_next_allowed_at, r.start_interval_us AS stored_user_interval_us,
r.policy_version AS user_policy_version, statement_timestamp() AS observed_at
FROM scheduler_user_queues q JOIN scheduler_partitions p
ON p.namespace = q.namespace AND p.tenant = q.tenant AND p.provider = q.provider
LEFT JOIN LATERAL (SELECT job_id, user_sequence, cost, state, ready_at, expires_at,
cancellation_requested FROM scheduler_jobs
WHERE namespace = q.namespace AND tenant = q.tenant AND provider = q.provider
AND effective_user = q.effective_user AND user_sequence = q.head_sequence
LIMIT 1) j ON true
LEFT JOIN scheduler_user_rates r ON r.scope = p.user_rate_scope AND r.namespace = p.namespace
AND r.tenant = CASE WHEN p.user_rate_scope = 'namespace' THEN '' ELSE p.tenant END
AND r.provider = CASE WHEN p.user_rate_scope = 'provider' THEN p.provider ELSE '' END
AND r.effective_user = q.effective_user
WHERE q.namespace = 'synthetic' AND q.tenant = 'tenant' AND q.provider = 'dense' AND q.effective_user = 'user-00050';

ROLLBACK;
