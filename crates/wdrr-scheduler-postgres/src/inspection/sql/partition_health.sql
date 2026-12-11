SELECT namespace, tenant, provider, mode, user_rate_scope, display_alias,
       pending_count, max_pending, max_user_pending, in_flight, max_in_flight,
       unstarted, max_unstarted, coordinator_fence, coordinator_expires_at,
       coordinator_owner, provider_start_interval_us, provider_next_slot_at,
       provider_rate_version, provider_concurrency_version, unstarted_capacity_version,
       statement_timestamp() AS observed_at
FROM scheduler_partitions
WHERE namespace = $1 AND tenant = $2 AND provider = $3
