-- The ring order is partition-local. Preserve uniqueness within a partition
-- without a global ring-position index that can scan unrelated inactive rows.
ALTER TABLE scheduler_user_queues
    DROP CONSTRAINT IF EXISTS scheduler_user_queues_ring_position_key;

CREATE UNIQUE INDEX IF NOT EXISTS scheduler_queue_ring_position
    ON scheduler_user_queues (namespace, tenant, provider, ring_position);
