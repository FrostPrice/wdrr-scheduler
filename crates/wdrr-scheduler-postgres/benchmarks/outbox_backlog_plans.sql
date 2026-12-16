-- Run with psql -X -v ON_ERROR_STOP=1 -f outbox_backlog_plans.sql against a disposable database.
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


-- One delivery per other job; a longer history for the dense point lookup.
INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body)
SELECT 'delivery-' || job_id, job_id, 1, 'job.updated', 1, ''::bytea
FROM scheduler_jobs WHERE job_id <> 'job-dense-user-00050';
INSERT INTO scheduler_outbox (delivery_id, job_id, transition_version, event_type, payload_version, body)
SELECT 'history-' || n, 'job-dense-user-00050', n, 'job.updated', 1, ''::bytea
FROM generate_series(1, 1000) AS versions(n);
ANALYZE scheduler_outbox;
SELECT version();


-- Mix published and claimed history while retaining a large unpublished prefix.
UPDATE scheduler_outbox SET published_at = statement_timestamp()
WHERE transition_version % 2 = 0;
UPDATE scheduler_outbox SET claim_generation = 1,
    claim_expires_at = statement_timestamp() + interval '1 hour'
WHERE published_at IS NULL AND delivery_id LIKE 'history-%';
ANALYZE scheduler_outbox;

\echo 'Unpublished first page'
EXPLAIN (ANALYZE, BUFFERS)
SELECT delivery_id, job_id, transition_version, event_type, payload_version,
octet_length(body)::bigint AS body_size, created_at, published_at,
claim_generation, claim_expires_at, statement_timestamp() AS observed_at
FROM scheduler_outbox WHERE published_at IS NULL
ORDER BY created_at, delivery_id LIMIT 10;

-- OFFSET is used only to choose a late fixture cursor, never by the adapter.
SELECT created_at AS cursor_created_at, delivery_id AS cursor_delivery_id
FROM scheduler_outbox WHERE published_at IS NULL
ORDER BY created_at, delivery_id OFFSET 5000 LIMIT 1
\gset
\echo 'Unpublished continuation after a late cursor'
EXPLAIN (ANALYZE, BUFFERS)
SELECT delivery_id, job_id, transition_version, event_type, payload_version,
octet_length(body)::bigint AS body_size, created_at, published_at,
claim_generation, claim_expires_at, statement_timestamp() AS observed_at
FROM scheduler_outbox WHERE published_at IS NULL AND (created_at, delivery_id) > (:'cursor_created_at'::timestamptz, :'cursor_delivery_id')
ORDER BY created_at, delivery_id LIMIT 10;

\echo 'Health sample with a 100-delivery budget'
EXPLAIN (ANALYZE, BUFFERS)
WITH bounded AS (
SELECT created_at, delivery_id, claim_generation, claim_expires_at
FROM scheduler_outbox WHERE published_at IS NULL
ORDER BY created_at, delivery_id LIMIT (100::bigint + 1)
), sample AS (
SELECT *, row_number() OVER (ORDER BY created_at, delivery_id) AS position
FROM bounded
) SELECT statement_timestamp() AS observed_at,
count(*) FILTER (WHERE position <= 100) AS sampled_count,
count(*) <= 100 AS complete,
min(created_at) FILTER (WHERE position <= 100) AS oldest_created_at,
count(*) FILTER (WHERE position <= 100 AND claim_generation < 9223372036854775807
AND COALESCE(claim_expires_at, created_at) <= statement_timestamp()) AS ready_to_claim,
count(*) FILTER (WHERE position <= 100 AND claim_generation < 9223372036854775807
  AND claim_expires_at IS NULL AND created_at > statement_timestamp()) AS not_yet_eligible,
count(*) FILTER (WHERE position <= 100 AND claim_expires_at > statement_timestamp()) AS claimed,
count(*) FILTER (WHERE position <= 100 AND claim_generation = 9223372036854775807
AND (claim_expires_at IS NULL OR claim_expires_at <= statement_timestamp())) AS generation_exhausted,
count(*) FILTER (WHERE position <= 100 AND (claim_generation < 0
OR (claim_generation = 0 AND claim_expires_at IS NOT NULL))) AS invalid_count
FROM sample;
ROLLBACK;
