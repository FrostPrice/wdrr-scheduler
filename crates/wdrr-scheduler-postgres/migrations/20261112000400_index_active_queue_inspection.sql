-- Inspection includes held queues; scheduling's active-ring index excludes them.
CREATE INDEX IF NOT EXISTS scheduler_inspect_active_queues
    ON scheduler_user_queues (namespace, tenant, provider, ring_position)
    WHERE pending_count > 0;
