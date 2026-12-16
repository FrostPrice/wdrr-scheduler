-- Run against a disposable database with psql -X -v ON_ERROR_STOP=1.
-- Synthetic sparse/dense profiles; all DDL and data roll back.
BEGIN;
\ir ../migrations/202609250001_create_scheduler_schema.sql
\ir ../migrations/20260928143045_allow_global_audit_scope.sql
\ir ../migrations/20260929104010_scope_ring_position_uniqueness.sql
\ir ../migrations/20260929112000_record_claim_handoff.sql
\ir ../migrations/20260929142700_record_attempt_start.sql
\ir ../migrations/20260930111529_index_unstarted_handoff_expiry.sql
\ir ../migrations/20260930114240_record_max_lease_deadline.sql
\ir ../migrations/20260930134517_lease_outbox_publication.sql
\ir ../migrations/20261006000001_add_audit_effective_user.sql
\ir ../migrations/20261007000001_record_head_repair_audit.sql
\ir ../migrations/20261013000000_index_global_active_jobs.sql
\ir ../migrations/20261013182744_record_counter_repair_audit.sql
\ir ../migrations/20261111000000_record_queue_state_repair.sql
\ir ../migrations/20261111000100_index_partition_due_jobs.sql
\ir ../migrations/20261111000200_record_policy_control_audit.sql
\ir ../migrations/20261112000000_record_provider_rate_policy.sql
\ir ../migrations/20261112000100_track_legacy_provider_starts.sql
\ir ../migrations/20261112000200_record_partition_operational_controls.sql
\ir ../migrations/20261112000300_record_unstarted_capacity_policy.sql
\ir ../migrations/20261112000400_index_active_queue_inspection.sql

\ir ../migrations/20261211160000_add_display_aliases.sql
\ir ../migrations/20261216173100_index_inspection_filters.sql
\ir ../migrations/20261216182700_enforce_one_lease_per_fifo.sql

INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight,
    user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost,
    max_deficit, max_inline_payload_bytes, max_pending, max_user_pending,
    pending_count, provider_start_interval_us, max_in_flight, max_unstarted)
SELECT 'synthetic', 'tenant', profile, 1, 'provider', 1000, 1, 1, 1, 1,
       1024, 20000, 2000, active_count, 1000, 2, 2
FROM (VALUES ('sparse', 100), ('dense', 10000)) AS profiles(profile, active_count);

INSERT INTO scheduler_user_queues (namespace, tenant, provider, effective_user,
    next_sequence, head_sequence, weight, pending_count, held)
SELECT 'synthetic', 'tenant', profile, 'user-' || lpad(n::text, 5, '0'),
       CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 2 ELSE 1 END,
       CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 1 ELSE NULL END,
       1, CASE WHEN profile = 'dense' OR n % 100 = 0 THEN 1 ELSE 0 END,
       (n / 100) % 3 = 0
FROM (VALUES ('sparse'), ('dense')) AS profiles(profile)
CROSS JOIN generate_series(1, 10000) AS users(n);

INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user,
    user_sequence, application_reference, cost, payload_kind, payload_version,
    payload_bytes, expires_at)
SELECT 'job-' || provider || '-' || effective_user, namespace, tenant, provider,
       effective_user, 1, 'synthetic', 1, 'inline', 1, ''::bytea,
       clock_timestamp() + interval '1 day'
FROM scheduler_user_queues WHERE pending_count > 0;

-- Deep terminal history must not turn each exact stored-head lookup into a scan.
UPDATE scheduler_user_queues SET next_sequence = 1002, head_sequence = 1001
WHERE provider = 'dense' AND effective_user = 'user-00050';
UPDATE scheduler_jobs SET user_sequence = 1001 WHERE job_id = 'job-dense-user-00050';
INSERT INTO scheduler_jobs (job_id, namespace, tenant, provider, effective_user,
    user_sequence, application_reference, cost, payload_kind, payload_version,
    payload_bytes, state, expires_at)
SELECT 'history-' || n, 'synthetic', 'tenant', 'dense', 'user-00050', n,
       'synthetic', 1, 'inline', 1, ''::bytea, 'succeeded', clock_timestamp()
FROM generate_series(1, 1000) AS history(n);

-- Enough unrelated partitions to exercise the point-query primary key.
INSERT INTO scheduler_partitions (namespace, tenant, provider, default_weight,
    user_rate_scope, user_start_interval_us, base_quantum, max_weight, max_job_cost,
    max_deficit, max_inline_payload_bytes, max_pending, max_user_pending,
    provider_start_interval_us, max_in_flight, max_unstarted)
SELECT 'background', 'tenant', 'provider-' || n, 1, 'provider', 1000, 1, 1, 1,
       1, 1024, 20000, 2000, 1000, 2, 2
FROM generate_series(1, 1000) AS partitions(n);

UPDATE scheduler_user_queues SET display_alias = 'rare'
WHERE effective_user IN ('user-09000','user-09900','user-10000');
UPDATE scheduler_partitions SET display_alias = 'rare' WHERE provider = 'provider-999';
ANALYZE scheduler_partitions;
ANALYZE scheduler_user_queues;
ANALYZE scheduler_jobs;
SELECT version();

-- Query bodies match the SQL embedded by the inspection adapters.
PREPARE partition_health (text, text, text) AS
SELECT namespace, tenant, provider, mode, user_rate_scope, display_alias,
       pending_count, max_pending, max_user_pending, in_flight, max_in_flight,
       unstarted, max_unstarted, coordinator_fence, coordinator_expires_at,
       coordinator_owner, provider_start_interval_us, provider_next_slot_at,
       provider_rate_version, provider_concurrency_version, unstarted_capacity_version,
       statement_timestamp() AS observed_at
FROM scheduler_partitions
WHERE namespace = $1 AND tenant = $2 AND provider = $3;
PREPARE active_queues (text, text, text, bigint, bigint, text) AS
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
ORDER BY q.ring_position;
\echo 'Partition health: sparse'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE partition_health('synthetic', 'tenant', 'sparse');
\echo 'Active queues, eleven candidates: sparse'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'sparse', 0, 11, NULL);
\echo 'Partition health: dense'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE partition_health('synthetic', 'tenant', 'dense');
\echo 'Active queues, eleven candidates: dense'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 0, 11, NULL);
\echo 'Dense continuation through deep terminal history'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 10049, 11, NULL);
\echo 'Preparation checks for leases with the queue lock'
EXPLAIN (ANALYZE, BUFFERS)
SELECT weight, deficit, visit_funded, pending_count, head_sequence, held,
   EXISTS (SELECT FROM scheduler_jobs j
           WHERE j.namespace=q.namespace AND j.tenant=q.tenant
           AND j.provider=q.provider AND j.effective_user=q.effective_user
           AND j.state='leased') AS fifo_leased
FROM scheduler_user_queues q WHERE namespace = 'synthetic' AND tenant = 'tenant'
AND provider = 'dense' AND ring_position = 10050 FOR UPDATE;
\echo 'Non-locking active sequence check for a blocked FIFO'
EXPLAIN (ANALYZE, BUFFERS)
SELECT user_sequence FROM scheduler_jobs
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense' AND effective_user = 'user-00050'
  AND state IN ('pending', 'leased', 'retry_wait')
ORDER BY user_sequence LIMIT 1;
\echo 'Preparation through deep terminal history'
EXPLAIN (ANALYZE, BUFFERS)
WITH head AS MATERIALIZED (
    SELECT user_sequence, job_id, cost, state, ready_at, expires_at, cancellation_requested
    FROM scheduler_jobs WHERE namespace = 'synthetic' AND tenant = 'tenant'
    AND provider = 'dense' AND effective_user = 'user-00050'
    AND state IN ('pending', 'leased', 'retry_wait')
    ORDER BY user_sequence LIMIT 1 FOR UPDATE
) SELECT head.*, clock_timestamp() AS observed_at FROM head;
\echo 'FIFO lock through deep terminal history'
EXPLAIN (ANALYZE, BUFFERS)
SELECT user_sequence, job_id, state, ready_at, expires_at, cancellation_requested, cost,
       original_user, application_reference, payload_kind, payload_version,
       payload_bytes, payload_reference, previous_attempts
FROM scheduler_jobs
WHERE namespace = 'synthetic' AND tenant = 'tenant' AND provider = 'dense'
  AND effective_user = 'user-00050' AND state IN ('pending', 'leased', 'retry_wait')
ORDER BY user_sequence LIMIT 1 FOR UPDATE;
\echo 'Missing and sparse exact filters with a one-row page and lookahead'
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 0, 2, 'missing');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 0, 2, 'rare');
SET LOCAL plan_cache_mode = force_generic_plan;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 0, 2, 'missing');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE active_queues('synthetic', 'tenant', 'dense', 0, 2, 'rare');
\echo 'Partition search: missing and sparse provider matches'
PREPARE filtered_partitions (text, text, text, bigint, text) AS
(SELECT namespace, tenant, provider, mode, user_rate_scope, display_alias,
    pending_count, max_pending, max_user_pending, in_flight, max_in_flight,
    unstarted, max_unstarted, coordinator_fence, coordinator_expires_at
    FROM scheduler_partitions
    WHERE (namespace, tenant, provider) > ($1, $2, $3)
      AND provider = $5
    ORDER BY namespace, tenant, provider LIMIT $4)
UNION
(SELECT namespace, tenant, provider, mode, user_rate_scope, display_alias,
    pending_count, max_pending, max_user_pending, in_flight, max_in_flight,
    unstarted, max_unstarted, coordinator_fence, coordinator_expires_at
    FROM scheduler_partitions
    WHERE (namespace, tenant, provider) > ($1, $2, $3)
      AND display_alias = $5
    ORDER BY namespace, tenant, provider LIMIT $4)
ORDER BY namespace, tenant, provider LIMIT $4;
EXPLAIN (ANALYZE, BUFFERS) EXECUTE filtered_partitions('', '', '', 1, 'missing');
EXPLAIN (ANALYZE, BUFFERS) EXECUTE filtered_partitions('', '', '', 1, 'rare');
ROLLBACK;
