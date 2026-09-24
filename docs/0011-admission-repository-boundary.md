# 0011 — Admission repository boundary

Status: Accepted for the Milestone 1 admission-port slice. Superseded by: none.

## Context

Application replicas must be able to retry admission after a timeout without
allocating another FIFO position or charging capacity twice. A storage failure
near commit can leave the caller uncertain whether the first attempt succeeded.
The crate has a `NewJob` contract but no durable repository or schema yet.

## Decision

- `AdmissionRepository` is an object-safe asynchronous port. Its `admit`
  operation owns the durable transaction and returns a success outcome only
  after a definitive committed result is known.
- `Accepted` means a new job, FIFO position, and capacity charge committed.
  `AlreadyPresent` means a retained job with the same ID and identical
  immutable `NewJob` fields was admitted earlier; it does not allocate or
  charge again. Reusing a retained ID with different input is a conflict.
  A payload reference is compared by its stored version and key, not by
  dereferencing application-owned content. The future schema must preserve
  enough canonical input to detect differences even if PostgreSQL timestamp
  precision or payload storage differs from the in-memory representation.
- The repository checks retained admission before current deadline and policy
  checks, so a late retry of the original request resolves to `AlreadyPresent`
  even after policy or time has changed. A new request is validated with
  PostgreSQL server time and authoritative policy/capacity state.
- An unavailable result can be ambiguous if the connection fails near commit.
  Callers retry with the **same** job ID to resolve it; they must not infer that
  no row was committed. Error display stays sanitized.
- Redis and event publication are outside the admission transaction. Any
  required outbox event is inserted transactionally with admission.

## Consequences

The port expresses the retry contract but does not implement it. Milestone 0
still decides job-ID uniqueness scope, idempotency retention, and policy
details; Milestone 2 must provide a PostgreSQL implementation and concurrent
integration tests for duplicate requests, conflicting input, quota accounting,
deadlines, and uncertain commit recovery.

See the [active design](0002-wdrr-scheduler-design.md),
[core contract](0005-core-contracts.md), and
[milestone plan](0003-implementation-plan.md).
