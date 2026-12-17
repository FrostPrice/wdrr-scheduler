-- SQLx decodes timestamptz by adding microseconds to the PostgreSQL epoch.
-- All finite PostgreSQL dates fit Chrono's lower bound. Its last supported
-- year is 262142. LEAST / GREATEST ignore NULL, which is valid for optional
-- fields. Replaying these named checks never rewrites stored timestamps.
ALTER TABLE scheduler_jobs
    DROP CONSTRAINT IF EXISTS scheduler_jobs_timestamp_range,
    ADD CONSTRAINT scheduler_jobs_timestamp_range CHECK (
        LEAST(ready_at, expires_at, admitted_at, lease_expires_at, handoff_expires_at,
              claimed_at, attempt_started_at, max_lease_expires_at, terminal_at) > '-infinity'::timestamptz
        AND GREATEST(ready_at, expires_at, admitted_at, lease_expires_at, handoff_expires_at,
                     claimed_at, attempt_started_at, max_lease_expires_at, terminal_at)
            < TIMESTAMPTZ '262143-01-01 00:00:00+00');

ALTER TABLE scheduler_partitions
    DROP CONSTRAINT IF EXISTS scheduler_partitions_timestamp_range,
    ADD CONSTRAINT scheduler_partitions_timestamp_range CHECK (
        LEAST(provider_next_slot_at, provider_last_start_at, coordinator_expires_at) > '-infinity'::timestamptz
        AND GREATEST(provider_next_slot_at, provider_last_start_at, coordinator_expires_at)
            < TIMESTAMPTZ '262143-01-01 00:00:00+00');

ALTER TABLE scheduler_user_rates
    DROP CONSTRAINT IF EXISTS scheduler_user_rates_timestamp_range,
    ADD CONSTRAINT scheduler_user_rates_timestamp_range CHECK (
        LEAST(next_allowed_at, last_start_at) > '-infinity'::timestamptz
        AND GREATEST(next_allowed_at, last_start_at) < TIMESTAMPTZ '262143-01-01 00:00:00+00');

ALTER TABLE scheduler_outbox
    DROP CONSTRAINT IF EXISTS scheduler_outbox_timestamp_range,
    ADD CONSTRAINT scheduler_outbox_timestamp_range CHECK (
        LEAST(created_at, published_at, claim_expires_at) > '-infinity'::timestamptz
        AND GREATEST(created_at, published_at, claim_expires_at) < TIMESTAMPTZ '262143-01-01 00:00:00+00');

ALTER TABLE scheduler_audit_reporting_deliveries
    DROP CONSTRAINT IF EXISTS scheduler_audit_reporting_deliveries_timestamp_range,
    ADD CONSTRAINT scheduler_audit_reporting_deliveries_timestamp_range CHECK (
        LEAST(enqueued_at, lease_expires_at, published_at) > '-infinity'::timestamptz
        AND GREATEST(enqueued_at, lease_expires_at, published_at) < TIMESTAMPTZ '262143-01-01 00:00:00+00');
