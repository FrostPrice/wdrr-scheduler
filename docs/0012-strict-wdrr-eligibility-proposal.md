# 0012 — Strict WDRR eligibility and bounded traversal proposal

Status: Superseded by [0013](0013-work-conserving-provider-flow.md). Historical
proposal; not an implementation contract.

## Context

The active design specifies positive cost, bounded deficit, one quantum per
visit, per-user/provider FIFO, and a persisted cursor. It leaves the exact
behavior of temporarily ineligible queues and bounded scans open. These rules
must be fixed before a PostgreSQL claim engine or reference model can be
implemented: different choices change fairness, database work, and recovery
after a coordinator failover.

## Proposed policy

1. A queue with a pending head belongs to its partition's durable ring even
   while its head is leased, retry-waiting, held, or user-rate-limited. An empty
   queue leaves the ring and resets its deficit to zero. New work on an empty
   queue joins at the ring tail with zero deficit.
2. Eligibility is checked from authoritative state at the claim decision.
   An expired head is transitioned or skipped for bounded expiry maintenance,
   not dispatched. A user-rate-limited, leased, retry-waiting, held, paused, or
   otherwise unready queue receives **no quantum** on that traversal. Its
   existing bounded residual deficit is retained, and the cursor moves on.
   Waking does not grant credit for missed visits.
3. A ready queue receives one quantum, capped at `max_deficit`, when a new
   visit begins. If its FIFO head fits, the claim spends that head's positive
   cost. The cursor may stay on that queue for a later provider opportunity
   if the leased head has completed, the next head is ready, and it fits the
   *remaining* deficit. A still-leased head makes the queue ineligible and
   causes the next traversal to move on. Retaining the cursor continues the
   same visit: it does not add another quantum at the next opportunity. The
   visit phase is durable alongside the cursor and deficit.
4. If the ready head costs more than the resulting deficit, the queue spends
   nothing and the cursor advances. It retains its bounded deficit and may
   gain another quantum on its next visit. A head above `max_deficit` is
   invalid configuration/admission, never a reason to spin indefinitely.
5. When the provider-wide rate slot or concurrency limit blocks all starts,
   the coordinator does not traverse queues or add credit merely to fill idle
   time. It returns the next known wake condition. This differs from the
   active design's suggestion that traversal may continue between provider
   opportunities; approval of this proposal would update that text.
6. A claim invocation examines at most a configured positive number of ring
   entries. That budget counts skipped entries and visits that only build
   deficit. It persists any changed deficit, cursor, and visit phase
   atomically. Exhausting the budget returns **continue**, not **idle**; the
   coordinator resumes from that position. A full pass with ready but
   over-cost heads also continues until credit can make progress. Only a
   pass with no currently eligible work may wait for a known wake time or the
   periodic PostgreSQL poll.
7. Redis may wake a coordinator or hint that a queue changed. It cannot
   choose a queue ahead of the persisted strict-mode cursor or suppress the
   authoritative traversal. PostgreSQL remains the source of ring membership,
   readiness, credit, and the claim decision.

## Consequences and trade-offs

Retaining residual credit across a temporary wait avoids throwing away earned
service, but a newly ready queue can spend its pre-wait residual. The cap on
deficit bounds that effect; it does not promise equal wall-clock service for
queues with different readiness. Resetting credit on every wait would reduce
that burst but penalize queues that briefly hit a rate slot or retry delay.

Pausing traversal when a provider-wide ceiling blocks starts avoids database
updates that cannot produce a claim. It may require extra visits when the
provider becomes available and a head costs more than one quantum. The
configured cost-to-quantum ratio, scan budget, and active-ring size therefore
need load tests; this proposal chooses no numeric defaults.

This policy does not change the strict-mode serialization or allow Redis to
become authoritative. It still needs transactional lock-order and fencing
tests in Milestone 3.

## Synthetic acceptance scenarios

The reference model and PostgreSQL tests should cover at least:

- Equal-cost, continuously backlogged queues with immediate lease completion
  and weights 1 and 2 approach a 1:2 dispatch share over repeated complete
  turns. A retained cursor cannot add quantum twice within one visit.
- A head costing more than one quantum eventually runs after enough visits;
  a bounded scan cannot report idle while this work can make progress.
- A sleeping queue gains no credit while asleep, retains at most its prior
  capped residual, and rejoins without overtaking its own FIFO head.
- Empty-to-nonempty admission begins with zero deficit at the ring tail.
- Provider-wide rate/concurrency blocking leaves cursor and deficits
  unchanged. Cross-provider user-rate blocking skips only the affected user.
- Budget exhaustion, coordinator restart, lost Redis hints, and queue wake-up
  all resume from durable cursor/phase state without losing a ready queue.

For an exact over-cost vector, take one ready queue with quantum 2, head cost
5, maximum deficit 6, and a scan budget of one entry. Consecutive visits
persist deficits 2, then 4, then 6; only the third visit claims the head and
leaves deficit 1. The first two invocations return **continue**, never **idle**.
These values are test fixtures, not proposed deployment defaults.

## Review before acceptance

Confirm or change two policy choices: retain bounded residual credit across
temporary ineligibility, and freeze traversal while a provider-wide ceiling
blocks starts. Then select a scan budget and cost-to-quantum range using a
synthetic benchmark profile. Until this review is complete, the active design
remains authoritative where it is explicit and this document remains a
proposal, not implemented behavior.

See the [active design](0002-wdrr-scheduler-design.md),
[architecture decisions](0001-architecture-decisions.md), and
[milestone plan](0003-implementation-plan.md).
