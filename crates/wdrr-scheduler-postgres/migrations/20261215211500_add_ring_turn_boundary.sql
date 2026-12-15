-- Snapshot the inclusive active tail when a fenced walk enters a turn.
ALTER TABLE scheduler_partitions
    ADD COLUMN IF NOT EXISTS ring_turn_end bigint;
