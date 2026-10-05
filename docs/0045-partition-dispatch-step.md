# 0045 — Bounded partition dispatch step

Status: Accepted implementation slice.

## Context

The PostgreSQL coordinator lease, ring preparation, and claim transactions
exist independently. A caller needs one fenced operation to connect them
without interpreting an exhausted ring scan as an idle partition.

## Decision

`wdrr-scheduler-runtime::PartitionDispatch::dispatch_once` acquires or extends
the partition coordinator lease, prepares at most the supplied positive number
of ring visits, then claims at most one provisional candidate with the same
coordinator fence. The caller supplies a ready worker and a fresh unique lease
token for each claim opportunity. Coordinator IDs must identify distinct
coordinator instances. The PostgreSQL transactions remain authoritative for
fencing, candidate validity, capacity, rate opportunity, and durable WDRR
state.

An exhausted visit budget or stale candidate returns `Continue`, so the caller
can promptly continue the ring walk. `NoActiveQueue` is reserved for an
authoritative ring walk with no active queue. Lease contention, a stale fence,
partition unavailability, capacity, and rate unavailability remain distinct.
An error from claim may represent an uncertain commit; the caller must not
reuse its token for a different claim.

## Consequences

This step does not start an attempt, invoke a provider, or charge start-rate
slots. A continuous dispatcher still needs worker readiness, token generation,
polling and wake-up policy, cancellation, and bounded concurrency. The
single-claim worker in [0044](0044-claimed-job-execution.md) handles a returned
claim. The ring and claim guarantees remain in
[0027](0027-fenced-ring-preparation.md) and
[0028](0028-fenced-postgres-claim.md).
