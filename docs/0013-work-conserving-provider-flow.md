# 0013 — Work-conserving strict WDRR and provider flow

Status: Accepted for strict-mode Milestone 0 semantics. Numeric performance
targets and deployment limits remain open. Superseded by: none.

The later [rate/concurrency decision](0014-provider-rate-and-concurrency.md)
clarifies that provider/user start-rate slots are charged at fenced attempt
start, not at candidate claim.
The [bounded handoff policy](0017-unstarted-lease-handoff-proposal.md)
clarifies that strict WDRR orders committed claims, while stalled or declined
handoffs may change actual provider call-start order.

## Context

The [earlier proposal](0012-strict-wdrr-eligibility-proposal.md) defined
sleeping credit and bounded traversal, but suggested freezing traversal when
the provider-wide rate or concurrency ceiling was closed. That could leave a
provider start opportunity unused while a coordinator discovers the next
eligible queue or builds enough deficit. The scheduler must keep provider
starts smooth under sufficient eligible demand, and one blocked user's FIFO
must not stop another user's FIFO.

## Decision

- The measured flow is **provider call starts**, not enqueue rate or provider
  completions. One strict partition reserves smooth start slots from
  PostgreSQL server time; attempt-start authorizations never occur early or
  create a catch-up burst.
  When enough independent, ready users and provider concurrency are available,
  the coordinator should fill successive configured start slots. Exact slot
  utilization and acceptable gaps are Milestone 0 performance targets, not a
  promise of perfect timing under database stalls or failover. The configured
  rate is a ceiling, not a minimum when eligible demand is absent.
- A user with a leased, retry-waiting, held, paused, expired, or
  user-rate-limited head is skipped without quantum or provider-rate charge.
  The coordinator continues from its durable ring cursor and may claim a
  different eligible user's head. A blocked user does not logically block
  other users in that provider partition or another provider partition.
  Users still contend for shared provider capacity under WDRR; this is not
  guaranteed zero latency or independent throughput per user.
- A nonempty user's queue remains in its durable ring during a temporary
  wait, retains only its bounded residual deficit, and earns no credit while
  ineligible. Waking grants no missed visits. Empty queues leave the ring and
  reset deficit; new work joins at the tail with zero deficit.
- On a new eligible visit, add quantum once, capped at `max_deficit`. Spend
  positive FIFO-head cost only on a committed claim. A retained cursor does
  not add quantum again in the same visit; if its head is still leased at the
  next opportunity, skip it. A ready over-cost head keeps its bounded credit
  and advances the cursor until later visits can fund it.
- Every bounded preparation transaction has a configured positive scan
  budget. Budget exhaustion with unresolved possible work means **continue
  promptly**, not **idle**. Persist cursor, visit phase, and changed deficits
  atomically so another coordinator can resume after failover. A blocked or
  costly queue cannot consume an unbounded transaction or hide later ready
  queues. The separate claim transaction consumes one prepared head under
  fresh locks.
- A closed provider-wide slot forbids a new start, but does not require the
  coordinator to freeze all selection work. It may do bounded PostgreSQL-
  authoritative traversal to prepare at most the next candidate ahead of
  the known slot or concurrency release. Such preparation consumes no
  provider/user rate slot or in-flight reservation and stops once a candidate
  is prepared. A queue-local ready visit during preparation may add its one
  bounded quantum; the persisted visit phase prevents adding it again when
  the slot opens. Readiness observed during preparation is provisional: the
  fenced claim transaction rechecks head, deadline, cost, prospective user
  rate, prospective provider rate, and concurrency; fenced attempt start
  rechecks and charges both rate slots.
  If it is no longer eligible, traversal continues promptly to another user.
  Preparation is an optimization, not a second authority or a license to
  accumulate unlimited credit while the provider is closed.
- Redis can wake a coordinator or provide a hint, but cannot reorder strict
  WDRR ahead of the durable cursor or make an eligible queue invisible.

## Preconditions and trade-offs

Equal per-user rate settings alone do not guarantee a full provider stream.
The aggregate eligible user rate must cover the provider start rate, enough
FIFO heads must be ready, the one-in-flight-head rule and provider concurrency
must allow starts, and claim processing must keep up with the slot interval.
Long handler calls, shared provider ceilings, PostgreSQL stalls, and failover
can create gaps. Completions can vary even when starts are smooth.

Bounded preselection can reduce an idle gap, but it adds PostgreSQL reads or
writes. Its benefit must be measured against claim latency, lock waits, and
database I/O; a cache hint alone cannot satisfy correctness. Retaining
residual deficit through a short wait can produce a bounded post-wake service
burst, but it does not let a sleeping queue accumulate new credit.

## Required verification

- With synthetic sustained eligible demand, measure provider-start slot
  utilization, start-gap distribution, claim p95/p99, and database work.
  Distinguish gaps caused by no eligible demand or full concurrency from gaps
  caused by traversal or database delay. Choose numeric acceptance thresholds
  in Milestone 0 before a cutover.
- Hold, rate-limit, lease, and retry one user while another is ready. The
  second user must continue to receive eligible provider opportunities. When
  its own rate and available concurrency suffice and its heads complete before
  the next slot, it should fill the provider slots by itself. The first user
  receives no new credit or provider reservation while blocked.
- Include mixed weights and costs, a head needing several quantum visits,
  a scan budget smaller than the active ring, lost Redis hints, a candidate
  becoming stale before its slot, and coordinator takeover during preparation.
- Verify provider-wide rate and concurrency ceilings are never exceeded and
  a missed slot cannot cause a catch-up burst.

For a synthetic isolation vector, give a provider one start slot per second,
two backlogged users with equal one-per-second user limits, and immediately
completing heads. Hold the first user before the first slot. The second user
can take each successive slot; the held user takes none and earns no new
quantum. These rates illustrate the test, not deployment defaults.

The remaining Milestone 0 work chooses numeric ranges, scan budget, target
slot utilization and queue-age bounds, and the representative synthetic load
profile. The [pure WDRR decision tests](0020-pure-wdrr-decision-engine.md)
cover blocked-user progress in a small reference ring. The
[claim](0028-fenced-postgres-claim.md) and
[attempt-start](0029-fenced-attempt-start.md) adapters now cover their durable
transactions; coordinator dispatch and provider-call flow tests remain open.

See the [active design](0002-wdrr-scheduler-design.md),
[architecture decisions](0001-architecture-decisions.md), and
[milestone plan](0003-implementation-plan.md).
