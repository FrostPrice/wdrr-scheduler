ALTER TABLE scheduler_partitions
    ADD COLUMN IF NOT EXISTS display_alias text
    CHECK (octet_length(display_alias) BETWEEN 1 AND 255);

ALTER TABLE scheduler_user_queues
    ADD COLUMN IF NOT EXISTS display_alias text
    CHECK (octet_length(display_alias) BETWEEN 1 AND 255);
