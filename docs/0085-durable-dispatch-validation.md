# 0085 — Durable WDRR dispatch validation

Status: Implemented test-only validation slice.

## Context

The core reference ring proves queue-local credit policy, while existing durable
checks cover individual transactions and small dispatch workflows. The roadmap
still calls for durable WDRR/FIFO/rate/failure evidence and measured dispatch
behavior before production cutover. Retention validation under 0084 is merged.

## Decision

Add a test-only PostgreSQL/runtime validation package on its own capability branch.
Use real admission, audited queue controls, coordinator acquisition, preparation,
claim, attempt-start, retry, decline and success completion adapters. Compare
committed claims and persisted credit with a small independent arithmetic oracle
for finite FIFO queues under sequential immediate completion. Cover scan budgets
one and four, unequal weights, costs above quantum and mixed per-queue costs.
The oracle must not call WdrCredit or production selection helpers. Hand-checked
weighted prefixes keep the oracle accountable to the accepted policy.

Separate scenarios exercise held/future-retry/leased head isolation, capacity
refusal without speculative debit, competing coordinators and takeover while a
job lease remains valid, provider start-rate gating, and a shared tenant-user
start-rate race across two provider partitions. Fixtures may expire a coordinator
lease explicitly for deterministic takeover; normal lifecycle writes use ports.
Competing acquisitions may briefly cause preparation/claim lock refusals. The
race checks at most one returned/stored claim, then bounded progress by the
recorded owner; it does not require an immediate claim under lock contention.

Record bounded numeric dispatch/start/completion distributions and full synthetic
workflow duration. Dispatch includes coordinator/preparation/claim transactions,
continuations are counted separately, and claims alone never count as provider
starts. These are database attempt authorizations, not network-start timings or
external execution. No inferred production SLO, fairness outside eligible demand,
exactly-once external execution, new scheduler mode or worker-pool API is added.

## Acceptance checklist

- [x] Independent finite-FIFO oracle with hand-checked weighted/cost prefixes.
- [x] Durable claim order, FIFO heads, deficit/funded state and counters agree
      with the oracle across cost/weight and bounded-scan cases.
- [x] Held, future retry and leased users do not hide eligible work or earn
      missed credit; rejected capacity does not debit a candidate.
- [x] Competing coordinators cannot both claim; takeover fences old scheduling
      authority while existing current-token job completion remains valid.
- [x] Provider spacing and cross-provider shared user-rate authorization remain
      atomic; failed starts retain normal decline/refund behavior.
- [x] Bounded synthetic baseline, reproducible commands and measurement limits.
- [x] Relevant regression checks and separately recorded milestone evidence.

## Consequences

This closes a specified validation slice, not every Milestone 3/7 exit criterion.
Long-running representative load, concurrent handler/worker throughput, numeric
fairness/service-level bounds and deployment failover acceptance remain separate.
Production contracts, schema, HTTP behavior and crate dependencies are unchanged
unless validation demonstrates a discrepancy requiring an explicit scoped fix.

Related: [0020](0020-pure-wdrr-decision-engine.md),
[0013](0013-work-conserving-provider-flow.md),
[0014](0014-provider-rate-and-concurrency.md),
[0045](0045-partition-dispatch-step.md),
[roadmap](0003-implementation-plan.md).


Reproduce the default and larger profiles using the
[baseline commands, captures and limits](../crates/wdrr-scheduler-runtime/benchmarks/README.md).
They exercise tiny deterministic rings and do not close representative-load or
concurrent-worker production acceptance.

## Generated scenarios and overlapping worker validation

Extend this same capability branch with bounded deterministic generated inputs
and actual overlapping ClaimWorker futures. No bundled worker-pool API or
production behavior is introduced.

- [x] Reuse the independent oracle comparison for generated unequal queue lengths,
      weights and per-job costs with reproducible seeds and scan budgets 1–4.
- [x] Bound case count, queue cardinality, FIFO length and execution duration;
      record seeds and inputs needed to reproduce failures.
- [x] Run real ClaimWorker/start/completion paths with channel-gated handlers,
      distinct worker identities, multiple active reservations and deliberately
      out-of-order completion.
- [x] Verify one leased head per user, no FIFO overtaking, bounded capacity,
      progress for another ready user while earlier handlers remain gated, exact
      counters and one terminal outbox intent per successful job.
- [x] Capture generated and controlled-worker results, rerun relevant regressions,
      and document eligibility and measurement limits. Gates model controlled
      handler behavior; they do not measure production provider throughput.

## Larger rings and draining populations

Extend the test-only oracle comparison to 8- and 32-user rings with unequal FIFO
lengths and costs. Compare identical input across scan budgets one and four as
queues drain, preserving exact claims, credit, FIFO and counters. These bounded
synthetic populations do not represent deployment traffic or sustained load.

- [x] Bound oracle visits and dispatch continuations using queue cardinality and
      the existing maximum head cost, rather than a three-user constant.
- [x] Verify both populations against the independent model and compare claim
      traces across budgets, including progress after short queues drain.
- [x] Record reproduction commands, PostgreSQL observations and regression checks.

## Empty-queue reactivation

- [x] Drain and refill the same users through real admission, using new job IDs
      and continuing durable FIFO sequence numbers.
- [x] Compare each fresh wave with the independent oracle across scan budgets
      one and four; check empty credit reset, persisted weights, counters and
      terminal outbox totals without fixture scheduling-state writes.
- [x] Record bounded reproduction and verification evidence. This controlled
      sequential refill is not concurrent admission or sustained-load acceptance.

## Concurrent admission and worker execution

- [x] Admit successors behind a leased head, a new user, and work for a drained
      user while real channel-gated ClaimWorker futures remain active.
- [x] Race these admissions with a released worker's durable completion; verify
      FIFO sequences, no leased-head overtaking, and progress for other users.
- [x] Check capacity, exact queue/partition/global counters, empty credit reset,
      and one successful attempt/outbox intent per admitted job under scan
      budgets one and four, with bounded duration and no fixture state writes.
- [x] Record reproduction and regression evidence. Controlled overlap does not
      establish sustained throughput, continuously eligible fairness or SLOs.

## Same-queue final completion and admission

- [x] Exercise admission before final completion, after final completion, and
      concurrently with final completion of the same user FIFO.
- [x] Repeat the boundary with real gated workers while another user stays
      leased, under scan budgets one and four; assert continued sequence/head,
      retained weight, exact counters and once-only success/outbox history.
- [x] Record bounded reproduction and regression evidence. Ordered controls
      cover both boundary states; concurrent polling does not force lock order.

## Bounded sustained producer/worker validation

- [x] Add a finite configurable workload with independent producers, one durable
      dispatch lane and bounded overlapping ClaimWorker futures on this branch.
- [x] Compare sparse and dense active subsets within the same registered-user
      cardinality, using fresh disposable databases and deterministic mixed costs.
- [x] Sample exact committed queue/partition/global invariants during work;
      verify FIFO handler entry, capacity and complete once-only terminal history.
- [x] Report operation latency, sampled PostgreSQL lock waits and client pool
      occupancy with explicit timing, sampling and workload limits.
- [x] Capture default and larger profiles, rerun relevant regressions, and record
      milestone evidence. Synthetic finite demand does not close production SLOs,
      fairness bounds, deployment failover, I/O or autovacuum acceptance.

## Repeated load comparisons

- [x] Bound configurable trial count and alternate sparse/dense order between
      trials, retaining a fresh database and full invariant checks per profile.
- [x] Label every workload distribution and observation with trial and position;
      preserve individual distributions rather than pooling percentile samples.
- [x] Verify schedule/order and trial bounds without environment mutation; capture
      repeated baseline and constrained pool/worker/handler configurations.
- [x] Record reproducible commands, regressions and measurement limits. Repeated
      finite synthetic trials do not establish statistical or production SLOs.

## Larger registered populations with fixed demand

- [x] Add bounded registered-queue configuration, retaining the same active-user
      mapping and workload size for comparisons across inactive populations.
- [x] Verify inactive queue snapshots remain unchanged, setup history/sequence
      accounting is exact, and all existing workload invariants still hold.
- [x] Capture repeated 128- and 1,024-queue populations with identical workload
      settings and alternating profile order; label cardinality in observations.
- [x] Record setup/observer overhead and measurement limits. Population growth
      alone does not isolate production index performance or establish SLOs.
