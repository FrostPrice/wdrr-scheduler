# 0003 — Delivery roadmap

Status: Library implementation and functional verification complete. Load and
application acceptance remain separate phases.

This roadmap summarizes delivery outcomes. The
[implementation inventory](implementation-status.md) retains the individual
requirements and their source/test evidence. The
[completion audit](decisions/delivery.md#decision-0110) records the verified
library matrix and named control surface.

Repository cleanup groups related implementation modules while preserving the
library contract. Its acceptance checklist and verification are maintained in
[0111](decisions/delivery.md#decision-0111).

## Milestones

| Milestone | Delivered outcome | Remaining acceptance |
| --- | --- | --- |
| 0 — Contract | Strict WDRR, FIFO, fences, independent rate/concurrency limits and bounded handoff policy | Application settings, workload profiles and measurable production targets |
| 1 — Foundation | Typed Rust contracts, application ports, clock boundary and workspace checks | Application adapters and configuration |
| 2 — Admission | Versioned schema, idempotent admission, exact quotas and audited provisioning | Representative query-plan and storage acceptance |
| 3 — Dispatch | Durable ring preparation, fenced claims, credit, shared rates and bounded worker handoff | Representative contention, fairness and utilization measurements |
| 4 — Reliability | Worker execution, retry/cancellation/expiry, lease recovery, outbox and bounded retention | Provider-specific interpretation, idempotency and maintenance load acceptance |
| 5 — Operations | Authorized management HTTP, audited controls/repair, diagnostics, metrics, tracing and reporting | Application authorization, observability and operating policy |
| 6 — Integration and resilience | Library fault/replay fixtures, runtime shutdown and application integration examples | Application-owned hosting, rollout, restore and resilience acceptance |
| 7 — Load and cutover | Preserved load fixtures and measurement tooling | Deferred workload/performance/storage validation and provider cutover |
| 8 — Optional partitioned mode | No required implementation | Measurement-gated future work; strict semantics must never change silently |

## Required invariants

- PostgreSQL owns FIFO, WDRR credit, rate slots, quota and lease state across replicas.
- Claims require a current coordinator fence; lifecycle writes require the current job lease.
- Provider calls run outside transactions. External execution is not exactly once.
- Weights cannot bypass rate or concurrency ceilings; blocked users cannot stall eligible users.
- Terminal transitions update FIFO, counters and transactional outbox atomically.
- Cache and read-only observations never authorize execution or repair.
- Admission retries remain idempotent after payload scrubbing; identity and audit history remain retained.

## Next phase

User-directed sequencing in [0094](decisions/delivery.md#decision-0094) places
load execution after functional implementation. Preserve the existing load
fixtures. Before application cutover, define representative workloads and
acceptance targets, then measure throughput, latency, contention, fairness,
start-slot utilization, recovery and maintenance/storage behavior. Synthetic
functional fixtures do not replace these measurements.

Applications own provider timeouts and idempotency, credentials and permissions,
pool sizing, hosting, rollout, monitoring and restore acceptance. Standalone
hosts, deployment assets and PgBouncer/orchestrator configuration are excluded
from library completion by [0109](decisions/delivery.md#decision-0109).

Retention is required and implemented as opt-in bounded payload/body scrubbing.
Physical deletion and audit pruning are not supplied. Quarantine/sideline and
successor release remain optional under [0083](decisions/lifecycle.md#decision-0083).
