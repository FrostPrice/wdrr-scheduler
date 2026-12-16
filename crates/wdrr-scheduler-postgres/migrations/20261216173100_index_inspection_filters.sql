-- Include held queues in inspection, just like the unfiltered ring page.
CREATE INDEX IF NOT EXISTS scheduler_inspect_active_alias
    ON scheduler_user_queues (namespace, tenant, provider, display_alias, ring_position)
    WHERE pending_count > 0 AND display_alias IS NOT NULL;

-- The partition primary key starts with namespace, not provider.
CREATE INDEX IF NOT EXISTS scheduler_inspect_provider
    ON scheduler_partitions (provider, namespace, tenant);
CREATE INDEX IF NOT EXISTS scheduler_inspect_provider_alias
    ON scheduler_partitions (display_alias, namespace, tenant, provider)
    WHERE display_alias IS NOT NULL;
