-- Old replicas write the slot and decrement the unstarted reservation in one
-- statement but do not know the new anchor column. Keep that write compatible.
CREATE OR REPLACE FUNCTION scheduler_track_legacy_provider_start()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.provider_rate_version = OLD.provider_rate_version
       AND NEW.provider_start_interval_us = OLD.provider_start_interval_us
       AND NEW.unstarted = OLD.unstarted - 1
       AND NEW.provider_next_slot_at IS NOT NULL
       AND NEW.provider_next_slot_at IS DISTINCT FROM OLD.provider_next_slot_at
       AND NEW.provider_last_start_at IS NOT DISTINCT FROM OLD.provider_last_start_at
    THEN
        NEW.provider_last_start_at := NEW.provider_next_slot_at
            - NEW.provider_start_interval_us * interval '1 microsecond';
    END IF;
    RETURN NEW;
END
$$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'scheduler_partitions'::regclass
        AND tgname = 'scheduler_partitions_legacy_provider_start') THEN
        CREATE TRIGGER scheduler_partitions_legacy_provider_start
            BEFORE UPDATE OF provider_next_slot_at ON scheduler_partitions
            FOR EACH ROW EXECUTE FUNCTION scheduler_track_legacy_provider_start();
    END IF;
END
$$;
