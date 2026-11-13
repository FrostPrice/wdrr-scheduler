-- Disposable PostgreSQL fixture; all schema and data changes roll back.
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
\ir ../migrations/20261113000000_record_retry_wake_audit.sql

INSERT INTO scheduler_partitions (namespace,tenant,provider,default_weight,user_rate_scope,user_start_interval_us,base_quantum,max_weight,max_job_cost,max_deficit,max_inline_payload_bytes,max_pending,max_user_pending,provider_start_interval_us,max_in_flight,max_unstarted)
VALUES ('synthetic','tenant','provider',1,'provider',1,1,1,1,1,16,20000,20000,1,2,1);
INSERT INTO scheduler_user_queues (namespace,tenant,provider,effective_user,weight,next_sequence,head_sequence,pending_count)
VALUES ('synthetic','tenant','provider','user',1,10002,10001,1);
INSERT INTO scheduler_jobs (job_id,namespace,tenant,provider,effective_user,user_sequence,application_reference,cost,payload_kind,payload_version,payload_bytes,expires_at)
SELECT 'job-' || n,'synthetic','tenant','provider','user',n,'synthetic',1,'inline',1,''::bytea,clock_timestamp()+interval '1 day'
FROM generate_series(1,10001) AS jobs(n);
INSERT INTO scheduler_outbox (delivery_id,job_id,transition_version,event_type,payload_version,body)
SELECT 'delivery-'||n,'job-10001',n,'job.updated',1,''::bytea FROM generate_series(1,10000) AS events(n);
ANALYZE scheduler_jobs;
ANALYZE scheduler_user_queues;
ANALYZE scheduler_outbox;
SELECT version();

-- These query bodies match the inspection adapter's embedded SQL.
PREPARE scoped_job (text,text,text,text,text) AS
SELECT j.job_id, j.namespace, j.tenant, j.provider, j.effective_user,
       j.user_sequence, j.cost, j.state, j.admitted_at, j.ready_at, j.expires_at,
       j.previous_attempts, j.transition_version, j.cancellation_requested,
       j.lease_owner, j.lease_expires_at, j.handoff_expires_at,
       j.max_lease_expires_at, j.attempt_started_at,
       EXISTS (SELECT 1 FROM scheduler_user_queues q
               WHERE q.namespace = j.namespace AND q.tenant = j.tenant
                 AND q.provider = j.provider AND q.effective_user = j.effective_user
                 AND q.head_sequence = j.user_sequence) AS is_queue_head
FROM scheduler_jobs j WHERE j.job_id = $1
 AND j.namespace=$2 AND j.tenant=$3 AND j.provider=$4 AND j.effective_user=$5;
PREPARE scoped_deliveries (text,text,text,text,text,bigint,bigint) AS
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
;

-- Point hit and wrong-scope miss; deep delivery continuation; empty and missing.
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_job ('job-10001','synthetic','tenant','provider','user');
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_job ('job-10001','synthetic','tenant','provider','other');
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_deliveries ('job-10001','synthetic','tenant','provider','user',9900,11);
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_deliveries ('job-10001','synthetic','tenant','provider','other',9900,11);
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_deliveries ('job-10000','synthetic','tenant','provider','user',0,11);
EXPLAIN (ANALYZE,BUFFERS) EXECUTE scoped_deliveries ('missing','synthetic','tenant','provider','user',0,11);
ROLLBACK;
