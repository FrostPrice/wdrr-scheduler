CREATE TABLE IF NOT EXISTS scheduler_capacity (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    pending_count bigint NOT NULL DEFAULT 0 CHECK (pending_count >= 0),
    max_pending bigint NOT NULL CHECK (max_pending > 0),
    CHECK (pending_count <= max_pending),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS scheduler_partitions (
    namespace text NOT NULL CHECK (octet_length(namespace) BETWEEN 1 AND 255),
    tenant text NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 255),
    provider text NOT NULL CHECK (octet_length(provider) BETWEEN 1 AND 255),
    mode text NOT NULL DEFAULT 'active' CHECK (mode IN ('active', 'paused', 'draining')),
    default_weight integer NOT NULL CHECK (default_weight > 0),
    user_rate_scope text NOT NULL CHECK (user_rate_scope IN ('provider', 'tenant', 'namespace')),
    user_start_interval_us bigint NOT NULL CHECK (user_start_interval_us > 0),
    base_quantum integer NOT NULL CHECK (base_quantum > 0),
    max_weight integer NOT NULL CHECK (max_weight > 0),
    max_job_cost integer NOT NULL CHECK (max_job_cost > 0),
    max_deficit bigint NOT NULL CHECK (max_deficit > 0),
    max_inline_payload_bytes bigint NOT NULL CHECK (max_inline_payload_bytes > 0),
    max_pending bigint NOT NULL CHECK (max_pending > 0),
    max_user_pending bigint NOT NULL CHECK (max_user_pending > 0),
    pending_count bigint NOT NULL DEFAULT 0 CHECK (pending_count >= 0),
    ring_cursor bigint,
    ring_turn_end bigint,
    CONSTRAINT scheduler_partitions_ring_bounds CHECK (
        (ring_cursor IS NULL AND ring_turn_end IS NULL) OR
        (ring_cursor IS NOT NULL AND ring_turn_end IS NOT NULL AND ring_cursor <= ring_turn_end)
    ),
    ring_turn bigint NOT NULL DEFAULT 0 CHECK (ring_turn >= 0),
    provider_next_slot_at timestamptz,
    provider_start_interval_us bigint NOT NULL CHECK (provider_start_interval_us > 0),
    max_in_flight integer NOT NULL CHECK (max_in_flight > 0),
    in_flight integer NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
    max_unstarted integer NOT NULL CHECK (max_unstarted > 0),
    unstarted integer NOT NULL DEFAULT 0 CHECK (unstarted >= 0),
    coordinator_owner text,
    coordinator_expires_at timestamptz,
    coordinator_fence bigint NOT NULL DEFAULT 0 CHECK (coordinator_fence >= 0),
    PRIMARY KEY (namespace, tenant, provider),
    CHECK (default_weight <= max_weight),
    CHECK (max_deficit >= max_job_cost),
    CHECK (max_deficit >= base_quantum::bigint * max_weight),
    CHECK (pending_count <= max_pending),
    CONSTRAINT scheduler_partitions_initial_concurrency_check CHECK (in_flight <= max_in_flight),
    CHECK (unstarted <= max_unstarted AND unstarted <= in_flight),
    CHECK (max_unstarted <= max_in_flight),
    CHECK ((coordinator_owner IS NULL) = (coordinator_expires_at IS NULL))
);

CREATE TABLE IF NOT EXISTS scheduler_user_rates (
    scope text NOT NULL CHECK (scope IN ('provider', 'tenant', 'namespace')),
    namespace text NOT NULL CHECK (octet_length(namespace) BETWEEN 1 AND 255),
    tenant text NOT NULL DEFAULT '' CHECK (octet_length(tenant) <= 255),
    provider text NOT NULL DEFAULT '' CHECK (octet_length(provider) <= 255),
    effective_user text NOT NULL CHECK (octet_length(effective_user) BETWEEN 1 AND 255),
    start_interval_us bigint NOT NULL CHECK (start_interval_us > 0),
    next_allowed_at timestamptz,
    policy_version bigint NOT NULL DEFAULT 1 CHECK (policy_version > 0),
    PRIMARY KEY (scope, namespace, tenant, provider, effective_user),
    CHECK ((scope = 'provider' AND tenant <> '' AND provider <> '') OR
           (scope = 'tenant' AND tenant <> '' AND provider = '') OR
           (scope = 'namespace' AND tenant = '' AND provider = ''))
);

CREATE TABLE IF NOT EXISTS scheduler_user_queues (
    ring_position bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    namespace text NOT NULL,
    tenant text NOT NULL,
    provider text NOT NULL,
    effective_user text NOT NULL CHECK (octet_length(effective_user) BETWEEN 1 AND 255),
    next_sequence bigint NOT NULL DEFAULT 1 CHECK (next_sequence > 0),
    head_sequence bigint,
    weight integer NOT NULL CHECK (weight > 0),
    deficit bigint NOT NULL DEFAULT 0 CHECK (deficit >= 0),
    visit_funded boolean NOT NULL DEFAULT false,
    pending_count bigint NOT NULL DEFAULT 0 CHECK (pending_count >= 0),
    held boolean NOT NULL DEFAULT false,
    PRIMARY KEY (namespace, tenant, provider, effective_user),
    FOREIGN KEY (namespace, tenant, provider)
        REFERENCES scheduler_partitions (namespace, tenant, provider),
    CHECK (head_sequence IS NULL OR (head_sequence > 0 AND head_sequence < next_sequence)),
    CHECK ((pending_count = 0) = (head_sequence IS NULL))
);
CREATE INDEX IF NOT EXISTS scheduler_active_ring ON scheduler_user_queues
    (namespace, tenant, provider, ring_position)
    WHERE pending_count > 0 AND NOT held;

CREATE TABLE IF NOT EXISTS scheduler_jobs (
    job_id text PRIMARY KEY CHECK (octet_length(job_id) BETWEEN 1 AND 255),
    namespace text NOT NULL,
    tenant text NOT NULL,
    provider text NOT NULL,
    effective_user text NOT NULL,
    user_sequence bigint NOT NULL CHECK (user_sequence > 0),
    original_user text CHECK (original_user IS NULL OR octet_length(original_user) BETWEEN 1 AND 255),
    application_reference text NOT NULL CHECK (octet_length(application_reference) BETWEEN 1 AND 255),
    cost integer NOT NULL CHECK (cost > 0),
    payload_kind text NOT NULL CHECK (payload_kind IN ('inline', 'reference')),
    payload_version integer NOT NULL CHECK (payload_version BETWEEN 1 AND 65535),
    payload_bytes bytea,
    payload_reference text,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'leased', 'retry_wait', 'succeeded', 'failed', 'expired', 'cancelled', 'sidelined')),
    ready_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    previous_attempts integer NOT NULL DEFAULT 0 CHECK (previous_attempts >= 0),
    lease_token text,
    lease_expires_at timestamptz,
    handoff_expires_at timestamptz,
    transition_version bigint NOT NULL DEFAULT 0 CHECK (transition_version >= 0),
    cancellation_requested boolean NOT NULL DEFAULT false,
    UNIQUE (namespace, tenant, provider, effective_user, user_sequence),
    FOREIGN KEY (namespace, tenant, provider, effective_user)
        REFERENCES scheduler_user_queues (namespace, tenant, provider, effective_user),
    CONSTRAINT scheduler_jobs_initial_payload_check
        CHECK ((payload_kind = 'inline' AND payload_bytes IS NOT NULL AND payload_reference IS NULL)
        OR (payload_kind = 'reference' AND payload_bytes IS NULL AND payload_reference IS NOT NULL
            AND octet_length(payload_reference) BETWEEN 1 AND 255)),
    CHECK ((state = 'leased') = (lease_token IS NOT NULL)),
    CHECK ((lease_token IS NULL AND lease_expires_at IS NULL AND handoff_expires_at IS NULL)
        OR (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL
            AND handoff_expires_at IS NOT NULL AND handoff_expires_at <= lease_expires_at))
);
CREATE INDEX IF NOT EXISTS scheduler_jobs_active_fifo ON scheduler_jobs
    (namespace, tenant, provider, effective_user, user_sequence)
    WHERE state IN ('pending', 'leased', 'retry_wait');
CREATE INDEX IF NOT EXISTS scheduler_jobs_expiry ON scheduler_jobs (expires_at)
    WHERE state IN ('pending', 'leased', 'retry_wait');
CREATE INDEX IF NOT EXISTS scheduler_jobs_lease_expiry ON scheduler_jobs (lease_expires_at)
    WHERE state = 'leased';

CREATE TABLE IF NOT EXISTS scheduler_outbox (
    delivery_id text PRIMARY KEY CHECK (octet_length(delivery_id) BETWEEN 1 AND 255),
    job_id text NOT NULL REFERENCES scheduler_jobs (job_id),
    transition_version bigint NOT NULL CHECK (transition_version > 0),
    event_type text NOT NULL CHECK (octet_length(event_type) BETWEEN 1 AND 255),
    payload_version integer NOT NULL CHECK (payload_version BETWEEN 1 AND 65535),
    body bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    UNIQUE (job_id, transition_version)
);
CREATE INDEX IF NOT EXISTS scheduler_outbox_backlog ON scheduler_outbox (created_at, delivery_id)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS scheduler_audit (
    audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace text NOT NULL,
    tenant text NOT NULL,
    provider text NOT NULL,
    job_id text,
    actor text NOT NULL CHECK (octet_length(actor) BETWEEN 1 AND 255),
    action text NOT NULL CHECK (octet_length(action) BETWEEN 1 AND 255),
    reason text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS scheduler_audit_partition ON scheduler_audit
    (namespace, tenant, provider, created_at DESC);
