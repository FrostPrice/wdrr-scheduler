-- Bootstrap once from the legacy smooth-start slot. Replays must not infer a
-- start from a policy-only slot on a row whose anchor intentionally remains null.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_attribute
        WHERE attrelid = 'scheduler_user_rates'::regclass
          AND attname = 'last_start_at' AND NOT attisdropped) THEN
        ALTER TABLE scheduler_user_rates ADD COLUMN last_start_at timestamptz;
        UPDATE scheduler_user_rates SET last_start_at = next_allowed_at
            - start_interval_us * interval '1 microsecond'
        WHERE next_allowed_at IS NOT NULL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid = 'scheduler_user_rates'::regclass
          AND conname = 'scheduler_user_rates_start_anchor_check') THEN
        ALTER TABLE scheduler_user_rates
            ADD CONSTRAINT scheduler_user_rates_start_anchor_check CHECK (
                last_start_at IS NULL OR
                (next_allowed_at IS NOT NULL AND last_start_at <= next_allowed_at)
            );
    END IF;
END
$$;

-- Legacy start writers advance only the slot. Policy writers must increment
-- the version; explicit-anchor start writers retain their supplied anchor.
CREATE OR REPLACE FUNCTION scheduler_track_legacy_user_start()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.policy_version = OLD.policy_version
       AND NEW.start_interval_us = OLD.start_interval_us
       AND NEW.next_allowed_at IS NOT NULL
       AND NEW.next_allowed_at IS DISTINCT FROM OLD.next_allowed_at
       AND NEW.last_start_at IS NOT DISTINCT FROM OLD.last_start_at
    THEN
        NEW.last_start_at := NEW.next_allowed_at
            - NEW.start_interval_us * interval '1 microsecond';
    END IF;
    RETURN NEW;
END
$$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'scheduler_user_rates'::regclass
          AND tgname = 'scheduler_user_rates_legacy_start') THEN
        CREATE TRIGGER scheduler_user_rates_legacy_start
            BEFORE UPDATE OF next_allowed_at ON scheduler_user_rates
            FOR EACH ROW EXECUTE FUNCTION scheduler_track_legacy_user_start();
    END IF;
END
$$;
