-- Version one is a closed allowlist. Never replace projected with an audit row.
-- Only bounded bodies cross the database connection. Invalid timestamps refuse
-- serialization rather than produce noncanonical or ambiguous UTC strings.
WITH validity AS MATERIALIZED (
    SELECT a.audit_id,
        (a.created_at IS NULL OR (isfinite(a.created_at) AND a.created_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.created_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.previous_provider_next_slot_at IS NULL OR (isfinite(a.previous_provider_next_slot_at) AND a.previous_provider_next_slot_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.previous_provider_next_slot_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.corrected_provider_next_slot_at IS NULL OR (isfinite(a.corrected_provider_next_slot_at) AND a.corrected_provider_next_slot_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.corrected_provider_next_slot_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.provider_rate_last_start_at IS NULL OR (isfinite(a.provider_rate_last_start_at) AND a.provider_rate_last_start_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.provider_rate_last_start_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.previous_retry_ready_at IS NULL OR (isfinite(a.previous_retry_ready_at) AND a.previous_retry_ready_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.previous_retry_ready_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.corrected_retry_ready_at IS NULL OR (isfinite(a.corrected_retry_ready_at) AND a.corrected_retry_ready_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.corrected_retry_ready_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.previous_user_next_slot_at IS NULL OR (isfinite(a.previous_user_next_slot_at) AND a.previous_user_next_slot_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.previous_user_next_slot_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.corrected_user_next_slot_at IS NULL OR (isfinite(a.corrected_user_next_slot_at) AND a.corrected_user_next_slot_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.corrected_user_next_slot_at < TIMESTAMPTZ '10000-01-01 00:00:00+00'))
        AND (a.user_rate_last_start_at IS NULL OR (isfinite(a.user_rate_last_start_at) AND a.user_rate_last_start_at >= TIMESTAMPTZ '0001-01-01 00:00:00+00' AND a.user_rate_last_start_at < TIMESTAMPTZ '10000-01-01 00:00:00+00')) AS valid
    FROM scheduler_audit a WHERE a.audit_id = $1
), encoded AS MATERIALIZED (
    SELECT a.created_at, row_to_json(projected)::text AS body
    FROM scheduler_audit a JOIN validity v USING (audit_id)
    CROSS JOIN LATERAL (SELECT
        1::integer AS schema_version,
        a.audit_id::text AS audit_id,
        a.previous_head_sequence::text AS previous_head_sequence,
        a.corrected_head_sequence::text AS corrected_head_sequence,
        a.previous_pending_count::text AS previous_pending_count,
        a.corrected_pending_count::text AS corrected_pending_count,
        a.previous_in_flight::text AS previous_in_flight,
        a.corrected_in_flight::text AS corrected_in_flight,
        a.previous_unstarted::text AS previous_unstarted,
        a.corrected_unstarted::text AS corrected_unstarted,
        a.previous_queue_head::text AS previous_queue_head,
        a.corrected_queue_head::text AS corrected_queue_head,
        a.previous_queue_pending::text AS previous_queue_pending,
        a.corrected_queue_pending::text AS corrected_queue_pending,
        a.previous_queue_weight::text AS previous_queue_weight,
        a.corrected_queue_weight::text AS corrected_queue_weight,
        a.previous_provider_interval_us::text AS previous_provider_interval_us,
        a.corrected_provider_interval_us::text AS corrected_provider_interval_us,
        a.previous_provider_rate_version::text AS previous_provider_rate_version,
        a.corrected_provider_rate_version::text AS corrected_provider_rate_version,
        a.previous_max_in_flight::text AS previous_max_in_flight,
        a.corrected_max_in_flight::text AS corrected_max_in_flight,
        a.previous_concurrency_version::text AS previous_concurrency_version,
        a.corrected_concurrency_version::text AS corrected_concurrency_version,
        a.previous_unstarted_capacity::text AS previous_unstarted_capacity,
        a.corrected_unstarted_capacity::text AS corrected_unstarted_capacity,
        a.previous_unstarted_capacity_version::text AS previous_unstarted_capacity_version,
        a.corrected_unstarted_capacity_version::text AS corrected_unstarted_capacity_version,
        a.retry_wake_transition_version::text AS retry_wake_transition_version,
        a.retention_window_us::text AS retention_window_us,
        a.retention_removed_bytes::text AS retention_removed_bytes,
        a.previous_user_interval_us::text AS previous_user_interval_us,
        a.corrected_user_interval_us::text AS corrected_user_interval_us,
        a.previous_user_rate_version::text AS previous_user_rate_version,
        a.corrected_user_rate_version::text AS corrected_user_rate_version,
        a.namespace AS namespace,
        a.tenant AS tenant,
        a.provider AS provider,
        a.job_id AS job_id,
        a.actor AS actor,
        a.action AS action,
        a.reason AS reason,
        a.scope AS scope,
        a.effective_user AS effective_user,
        a.previous_partition_mode AS previous_partition_mode,
        a.corrected_partition_mode AS corrected_partition_mode,
        a.previous_drain_mode AS previous_drain_mode,
        a.corrected_drain_mode AS corrected_drain_mode,
        a.retention_delivery_id AS retention_delivery_id,
        a.user_rate_scope AS user_rate_scope,
        a.reporting_source_id AS reporting_source_id,
        a.reporting_destination_id AS reporting_destination_id,
        to_char(a.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at,
        to_char(a.previous_provider_next_slot_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS previous_provider_next_slot_at,
        to_char(a.corrected_provider_next_slot_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS corrected_provider_next_slot_at,
        to_char(a.provider_rate_last_start_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS provider_rate_last_start_at,
        to_char(a.previous_retry_ready_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS previous_retry_ready_at,
        to_char(a.corrected_retry_ready_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS corrected_retry_ready_at,
        to_char(a.previous_user_next_slot_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS previous_user_next_slot_at,
        to_char(a.corrected_user_next_slot_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS corrected_user_next_slot_at,
        to_char(a.user_rate_last_start_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS user_rate_last_start_at
    ) projected
    WHERE v.valid
)
SELECT v.valid, e.created_at, octet_length(e.body)::bigint AS body_bytes,
    CASE WHEN octet_length(e.body) <= $2::bigint THEN e.body ELSE NULL END AS body
FROM validity v LEFT JOIN encoded e ON true
