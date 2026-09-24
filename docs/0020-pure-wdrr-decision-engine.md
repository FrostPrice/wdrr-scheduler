# 0020 — Pure strict-WDRR credit decisions

Status: Accepted for the Milestone 3 policy slice; durable claims remain open.
Superseded by: none.

## Context

The accepted [work-conserving policy](0013-work-conserving-provider-flow.md)
requires bounded WDRR credit, one quantum per eligible visit, progress past
blocked users, and a persistent cursor/visit phase. The
[handoff policy](0017-unstarted-lease-handoff-proposal.md) additionally
requires bounded refund when a claim never reaches attempt start. These rules
need deterministic tests before the PostgreSQL claim transaction is built.

## Decision

- The core exposes a pure, queue-local `WdrCredit` transition. It stores only
  the bounded deficit and whether the current cursor visit has received its
  quantum. `visit` distinguishes empty, blocked, underfunded, and affordable
  FIFO heads. An empty queue resets credit; a blocked queue gains none.
- A ready visit validates the current cost and weight, adds one capped quantum
  only if not already funded, and reports whether the FIFO head is affordable.
  `Affordable` is **not** permission to lease a job or start a call. Provider
  and user rate, concurrency, mode, deadline, FIFO-head identity, and current
  coordinator fence remain authoritative PostgreSQL checks.
- `commit_claim` spends head cost only after those checks in the same fenced
  claim transaction. It may retain the cursor when bounded residual credit
  covers a provisionally ready following FIFO head. The next opportunity
  rechecks that head; if the prior head is still leased, the queue is blocked
  and the cursor advances without a new quantum. Moving the cursor clears the
  visit phase but preserves residual deficit.
- `refund_unstarted` restores only the original claim cost up to the current
  deficit cap and returns any truncated amount for audit. The caller must
  fence and perform it exactly once, preserving cursor and visit phase. An
  older claimed cost remains refundable if the maximum *new* job cost was
  lowered. Restoring persisted credit above a lowered cap is rejected until
  an explicit, audited policy adjustment has capped it.
- The reference ring driver is deliberately in `tests/`. It uses a full small
  in-memory ring to prove sequences and scan-budget continuation; it is not
  the production hot path. A future coordinator must fetch bounded active
  queue rows, persist cursor, visit phase, credit, job lease, and provider
  reservation atomically, and continue scanning after budget exhaustion.

## Consequences and remaining work

Deterministic tests cover equal and mixed costs, weighted claim order,
blocked-user isolation, a still-leased retained head, underfunded visits,
bounded deficits across a small weight/cost matrix, and prestart refund.
They do not prove FIFO storage, lease fencing, transaction atomicity, global
rate ceilings, throughput, or crash recovery. No PostgreSQL schema,
coordinator, claim transaction, or worker is implemented by this slice.
Milestone 0 still needs operational scan-budget and service targets.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
