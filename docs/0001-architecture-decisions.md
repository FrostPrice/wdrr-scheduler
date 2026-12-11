# 0001 — WDRR scheduler architecture decisions

Status: Active baseline. Superseded by: none.
Quarantine/retention scope amended by [0083](decisions/lifecycle.md#decision-0083).

This document records the pre-implementation architecture baseline for
Milestone 0. For current behavior and subsequent amendments, see the
[active scheduler design](0002-wdrr-scheduler-design.md) and the
[decision index](decisions/README.md).

## 1. Global scheduler across container replicas

Applications may run many container replicas. Replicas are interchangeable
clients of one global scheduler; they must not maintain independent local WDRR
rings, rate buckets, cursors, deficits, or queues.

The durable strict-fairness key is normally:

```text
(namespace, tenant, provider)
```

Every scheduler container gets a unique runtime instance ID. It uses that ID to
acquire a short database-backed coordinator lease for a partition. Lease
takeover increments a monotonic scheduler fence. Only the current fence holder
may make WDRR claims or reserve provider capacity. Job leases have separate
fencing tokens, so a former coordinator or worker cannot complete work after
failover.

Kubernetes leases can reduce contention but are not the correctness mechanism.
PostgreSQL lease and fence checks are authoritative.

Provider calls are not serialized. Once a coordinator has created a valid job
lease, any healthy worker replica may process it, subject to provider
concurrency. This separates the small serialized control plane from the
horizontally scalable provider-worker data plane.

## 2. Provider queues

Each provider owns a separate logical scheduler queue and, by default, a
separate strict WDRR fairness partition:

```text
namespace / application
└── tenant
    ├── Provider A
    │   ├── effective user A FIFO
    │   └── effective user B FIFO
    ├── Provider B
    │   └── effective user A FIFO
    └── Provider C
        └── effective user A FIFO
```

A provider partition owns its WDRR cursor, user-queue deficits, provider start
rate, concurrency, pause/drain mode, coordinator lease/fence, retry policy,
pending capacity, provider handler, and operational metrics. A slow or paused
provider therefore cannot block a different provider.

The provider partition is a logical dispatch lane, not an additional durable
FIFO of jobs after WDRR selection. It exposes provider-level control and
inspection while WDRR chooses directly among eligible user FIFO heads. A
second staging FIFO could keep a now-ineligible user's work ahead of another
ready user. At most one provisional candidate may be prepared ahead of a
provider slot under [decision 0013](decisions/contracts.md#decision-0013);
it is revalidated before use and is not a second queue.

Each `(partition, effective user)` pair has one FIFO queue. The same user may
have independent FIFO queues at different providers; no global cross-provider
FIFO is promised.

User rate scope is explicit configuration, independent of provider queues:

| Scope | Effect |
| --- | --- |
| `provider_only` | User capacity is independent for each provider. |
| `tenant_global` | A user's rate slot is shared by all providers in one tenant. |
| `namespace_global` | A user's rate slot is shared by all applications using a namespace. |

Weight/quantum controls relative WDRR service share. User and provider rates
are absolute ceilings; weight cannot bypass either one.
Provider `start_rate` and `max_in_flight` are separately configurable and
persisted. Claim reserves a concurrency permit; fenced attempt start charges
the provider and scoped-user rate slots. The permit stays held until a fenced
exit or safe lease recovery; call start does not free it. See
[decision 0014](decisions/contracts.md#decision-0014) for dynamic changes and
[decision 0017](decisions/contracts.md#decision-0017) for bounded handoff
and claim-order fairness.
The [accepted strict-flow policy](decisions/contracts.md#decision-0013)
skips an ineligible user without letting that user's hold, retry, lease, or
rate limit stall another eligible user. Provider start flow can remain smooth
only when aggregate eligible demand and shared provider capacity suffice.

## 3. PostgreSQL and Redis responsibilities

PostgreSQL is the authoritative scheduler control plane and should use a
dedicated instance or cluster, not the same resource budget as application
write models or read-model projections.

PostgreSQL owns:

- jobs, FIFO heads, admission idempotency, quotas, and lifecycle state;
- WDRR cursor, weight, quantum, deficit, and partition configuration;
- coordinator/job leases, fences, user/provider rate reservations, and
  concurrency;
- transactional outbox and administrative audit history.

L1 process memory and L2 Redis are non-authoritative acceleration layers.

| Layer | Safe responsibilities | Must not own |
| --- | --- | --- |
| L1: process memory | Parsed configuration, short-lived policy cache, wake-up hints, management-read cache | Cursor, deficit, leases, rate reservations, pending jobs |
| L2: Redis | Versioned configuration cache, ready-queue candidate index, next-eligibility hints, read-side queue summaries, wake-up notifications | Authoritative WDRR state, FIFO order, job lifecycle, leases, quotas, rate state |

The cache projection is asynchronous and recoverable:

```text
PostgreSQL transaction commits
        ↓
outbox/cache projection updates Redis
        ↓
Redis suggests readiness or wakes the coordinator
        ↓
PostgreSQL traverses from its durable strict-mode cursor and revalidates
```

Redis loss, staleness, or unavailability may increase PostgreSQL reads or claim
latency, but must not lose work, violate FIFO, duplicate a lease, or change
fairness/rate correctness. PostgreSQL has a polling and indexed-query fallback.
Redis candidate hints cannot reorder strict WDRR ahead of the durable cursor.

Do not make Redis authoritative for cursor, deficit, rate slots, or leases in
the first version. That would create a two-store consistency and recovery
problem. Reconsider only if load tests prove PostgreSQL
claim coordination is the bottleneck after query/index and cache-index
optimization.

## 4. Capacity and performance assumptions

Total registered users are not the hot-path cost. The important measures are
provider-job admission rate, peak-to-average
ratio, active queues per provider, provider rate/concurrency, stored history volume,
and payload size.

The claim path must be bounded: it may inspect a configured finite number of
candidate queues but must not scan every user or every pending job. Job rows use
per-user FIFO heads and active-state partial indexes. Redis may provide
candidates, but PostgreSQL revalidation remains mandatory.

Before implementation, capture these workload inputs:

- provider-bound fraction of API traffic and 1/5/15-minute peak rates;
- active effective-user queues per provider at peak;
- application provider-client timeout, handler budget, start-rate, concurrency,
  retry, and business-deadline
  policies;
- job payload size, pending horizon, stored history volume, and total queue quota;
- claim p95/p99 latency, maximum eligible-queue age, failover, and recovery
  SLOs.

The initial benchmark matrix must include representative and stress-level
user counts, sparse and dense active sets, noisy/quiet weighted users,
rate-limited queues, replica churn, and cache loss. PostgreSQL lock waits,
transaction latency, I/O, autovacuum, index growth, and pool saturation are
release gates.

## 5. Application lifecycle ownership

The scheduler owns scheduling mechanics; applications own business meaning and
may drive lifecycle transitions through supported idempotent commands. An
application supplies a stable job ID, domain reference, and business deadline
at admission:

```text
NewJob { job_id, application_reference, expires_at, payload_or_reference }
```

For example, an application may have automation that clears an ingress request
at a configured deadline. It must send an idempotent `expire` or `cancel` command to
the scheduler rather than delete an ingress/job record directly. The scheduler
also persists `expires_at` and runs its own expiry reaper, so missed automation,
event loss, or a stopped container cannot leave work eligible past its deadline.

```text
Application automation or scheduler deadline reaper
        ↓
idempotent lifecycle transition
        ↓
job becomes expired/cancelled; FIFO head and counters advance
        ↓
transactional outbox emits lifecycle event
        ↓
application updates its aggregate/read model idempotently
```

The scheduler emits durable outbox events for admission, attempt start, retry,
success, failure, cancellation, and expiry as implemented by their adapters.
Quarantine/release events remain conditional future enhancements under 0083.
Applications consume these idempotently. Where possible, jobs contain a compact
payload reference rather than a duplicated large ingress payload; the
application retains ownership of its own data-retention policy.

## 6. Required retention and optional quarantine

[0083](decisions/lifecycle.md#decision-0083) makes retention and safe
cleanup required planned storage maintenance. Policies must distinguish terminal
jobs/payloads, published outbox history, and audit/history treatment, with
application-defined retention windows and bounded maintenance. Some metadata may
be retained indefinitely. The opt-in bounded payload-scrubbing capability is now implemented under
[0084](decisions/lifecycle.md#decision-0084). It retains identity/lifecycle/delivery
metadata and audit indefinitely, preserves admission retries through SHA-256
content comparison after scrubbing, and introduces no default TTL or row deletion.
Application policies configure separate terminal-payload/published-body windows.

Cleanup must preserve active/leased work, unpublished events, and records needed
for idempotency, audit, publication, or application reconciliation. Policy and
implementation must address deduplication horizons and foreign-key/outbox history
before deleting terminal job records. Required storage maintenance is independent
of supported business-deadline expiry, which stops expired active work executing.

Individual-job quarantine/sideline and linked successor release remain optional
under 0083. Existing audited queue hold/release is an implemented independent
control. If sideline is later introduced, its design must account for audit,
lease uncertainty, active quota removal, FIFO advancement, and outbox. Release
would admit an idempotently linked successor at the tail rather than restoring
an old FIFO position. These are conditional future enhancement constraints.

Applications retain ownership of business-data policies and storage provisioning.
Existing retained records and schema states are unchanged. No supported API may
raw-delete an active or leased scheduler job.

## 7. Strict versus partitioned scaling

Strict mode is the default. It preserves exact WDRR for committed claims and
the smooth provider-wide attempt-authorization ceiling inside one fairness
partition. Failed handoffs may reorder actual network starts. One small claim
decision is logically serialized, but provider calls remain horizontally
parallel.

If benchmarks prove one provider partition is a coordinator bottleneck,
partitioned mode may assign queues to stable shards and allocate provider
capacity by permit. It preserves exact WDRR only inside each shard and exposes
cross-shard fairness skew and allowed burst as an explicit configuration. It
must never silently replace the strict contract.
