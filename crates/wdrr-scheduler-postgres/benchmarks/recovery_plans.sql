-- Run against a disposable PostgreSQL database. All rows are synthetic.
BEGIN;
\ir ../migrations/202609250001_create_scheduler_schema.sql
\ir ../migrations/20260929142700_record_attempt_start.sql
\ir ../migrations/20260930111529_index_unstarted_handoff_expiry.sql
\ir ../migrations/20260930134517_lease_outbox_publication.sql
\ir ../migrations/20261215212500_index_outbox_delivery_eligibility.sql

INSERT INTO scheduler_partitions (
    namespace, tenant, provider, default_weight, user_rate_scope,
    user_start_interval_us, base_quantum, max_weight, max_job_cost,
    max_deficit, max_inline_payload_bytes, max_pending, max_user_pending,
    pending_count, provider_start_interval_us, max_in_flight, max_unstarted
) VALUES ('sample', 'tenant', 'provider', 1, 'provider', 1, 1, 1, 1,
          1, 16, 3000, 1, 3000, 1, 2000, 1000);

INSERT INTO scheduler_user_queues (
    namespace, tenant, provider, effective_user, next_sequence,
    head_sequence, weight, pending_count
)
SELECT 'sample', 'tenant', 'provider', n::text, 2, 1, 1, 1
FROM generate_series(1, 3000) AS n;

INSERT INTO scheduler_jobs (
    job_id, namespace, tenant, provider, effective_user, user_sequence,
    application_reference, cost, payload_kind, payload_version, payload_bytes,
    expires_at, state, lease_token, lease_expires_at, handoff_expires_at, attempt_started_at
)
SELECT n::text, 'sample', 'tenant', 'provider', n::text, 1, 'example',
       1, 'inline', 1, ''::bytea, statement_timestamp() + interval '1 day',
       CASE WHEN n <= 1000 THEN 'pending' ELSE 'leased' END,
       CASE WHEN n > 1000 THEN n::text END,
       CASE WHEN n > 1000 THEN statement_timestamp() + interval '1 hour' END,
       CASE WHEN n > 1000 THEN statement_timestamp() + interval '1 minute' END,
       CASE WHEN n > 2000 THEN statement_timestamp() END
FROM generate_series(1, 3000) AS n;

INSERT INTO scheduler_outbox (
    delivery_id, job_id, transition_version, event_type, payload_version,
    body, claim_generation, claim_expires_at
)
SELECT job_id, job_id, 1, 'example', 1, ''::bytea, 1, statement_timestamp() + interval '1 hour'
FROM scheduler_jobs;
ANALYZE scheduler_jobs;
ANALYZE scheduler_outbox;

EXPLAIN (ANALYZE, BUFFERS)
SELECT namespace, tenant, provider, effective_user, job_id FROM scheduler_jobs
WHERE state IN ('pending','retry_wait') AND expires_at <= statement_timestamp()
ORDER BY expires_at, job_id LIMIT 1;

EXPLAIN (ANALYZE, BUFFERS)
SELECT namespace, tenant, provider, effective_user, job_id, lease_token FROM scheduler_jobs
WHERE state = 'leased' AND attempt_started_at IS NULL AND NOT cancellation_requested
AND handoff_expires_at <= statement_timestamp() AND expires_at > statement_timestamp()
ORDER BY handoff_expires_at, job_id LIMIT 1;

EXPLAIN (ANALYZE, BUFFERS)
SELECT namespace, tenant, provider, effective_user, job_id, lease_token FROM scheduler_jobs
WHERE state = 'leased' AND attempt_started_at IS NOT NULL AND NOT cancellation_requested
AND lease_expires_at <= statement_timestamp() AND previous_attempts < 3
AND expires_at > statement_timestamp()
AND EXTRACT(EPOCH FROM expires_at - statement_timestamp()) * 1000000 > 1000000::bigint
ORDER BY lease_expires_at, job_id LIMIT 1;

EXPLAIN (ANALYZE, BUFFERS)
SELECT delivery_id FROM scheduler_outbox
WHERE published_at IS NULL AND claim_generation < 9223372036854775807
AND COALESCE(claim_expires_at, created_at) <= statement_timestamp()
ORDER BY COALESCE(claim_expires_at, created_at), delivery_id
FOR UPDATE SKIP LOCKED LIMIT 1;
ROLLBACK;
