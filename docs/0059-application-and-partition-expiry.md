# 0059 — Application and partition expiry

Status: Accepted Milestone 4 implementation slice.

## Context

The global unleased-job expiry reaper enforces business deadlines. Applications
also need to target one stable job ID and perform bounded cleanup within one
fairness partition, with caller identity in the audit history.

## Decision

`JobExpiryRepository` accepts a job ID, authorized actor, reason, application
expiry event, and outbox size limit. `PostgresExpiryRepository` implements it
using the existing global-capacity, partition, queue, and job lock order.
Immutable identity discovered before the transaction is revalidated after locks.

The command expires only `pending` or `retry_wait` work whose persisted deadline
has passed according to PostgreSQL time. It cannot shorten the business deadline.
Leased jobs return `Leased`, including expired and unstarted leases; the existing
lease-safe recovery adapters retain responsibility for them. An early job returns
`NotDue`, another terminal outcome returns `AlreadyTerminal`, and an unknown ID
returns `NotFound`.

Expiry uses the same transaction as the global reaper: state, FIFO head, all
pending counters, deterministic outbox delivery, and audit commit together.
A repeat returns `AlreadyExpired` with the original stored delivery and version,
even if the caller changes its event or reduces its body limit. Concurrent
commands and reapers release quota and emit the event once. Audit records use
the supplied actor and reason; global reaper records keep their existing actor.

`PartitionExpiryRepository` accepts a partition key, authorized actor, reason,
and positive `u16` candidate limit. Discovery orders due unleased jobs by deadline
then job ID within that exact partition. A forward partial index on
`(namespace, tenant, provider, expires_at, job_id)` supports that lookup.
Discovery uses `statement_timestamp()` as a stable database-time cutoff so it
can become an index range bound; each candidate's transaction rechecks the
current deadline using `clock_timestamp()` after acquiring locks.

Each discovered candidate commits independently. The returned batch contains
only jobs expired by that pass. Concurrently changed candidates are skipped;
a missing or empty partition returns an empty batch. An error can follow earlier
committed expiries. Callers repeat the pass after errors or to continue draining
backlog. Empty results say nothing about leased work, and neither port changes
provider or user start-rate slots or leased reservations.

## Consequences

Applications can request audited deadline enforcement without a global scan or
raw state changes. The application supplies authorization and opaque event bodies;
no management router or transport is bundled. Discovery bounds candidate count,
not lock wait time. The added index increases write and storage cost. Synthetic
query plans validate lookup shape, not production latency or throughput.
Quarantine/release remains optional. Retention policy and safe payload/history
cleanup are required planned work under
[0083](0083-required-retention-optional-quarantine.md).

Related: [unleased expiry](0036-unleased-expiry.md),
[leased expiry](0039-leased-deadline-expiry.md),
[active design](0002-wdrr-scheduler-design.md), and
[milestone plan](0003-implementation-plan.md).
