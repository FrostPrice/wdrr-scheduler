# 0103 — Bounded dispatch wake hints

Status: Implemented; package verification recorded in the milestone plan.

## Context

M3.05 requires a wake hint when no job is claimable. Current runners poll with
configured idle/retry delays. Local wall-clock arithmetic, an incomplete bounded
prefix, or a cache cannot prove that work will remain blocked. Future user heads
also share provider/user start slots and can expire before those slots become due.

## Decision

Add an independent `PartitionWakeInspectionRepository` core port addressed by
partition and existing `EligibilityLimit` (1–1000 active queues, plus lookahead).
It returns an optional `PartitionWakeHint`: database observation time, classified
sample count, explicit completeness, and optional next timed opportunity. Missing
partition is distinct from an empty active prefix. This is read-only scheduling
advice, not execution authority, coordinator ownership or a claim candidate.

The PostgreSQL inspection adapter uses the existing indexed bounded active-prefix
statement and shared queue blocker decoder. It takes no row locks and changes no
state. Classify only the requested prefix, never the lookahead. Decode errors in
the prefix refuse the read; malformed lookahead does not broaden observation.
For a complete prefix, consider only pending/retry heads whose blockers are purely
time gates: readiness, provider slot and scoped-user slot. Compute each time as
max(database observation, head readiness, provider slot, user slot), provided it
is strictly before the business deadline. Return the minimum over those heads.
No eligible timed head means no time hint. Incomplete prefixes always return no
time hint. Held, leased, paused, cancelled, expired, capacity-blocked or initial
policy-mismatched heads do not predict their own release. A due time still does
not establish WDRR credit, cursor order, sufficient handler budget or permission.

Add explicit opt-in runner and pool entry points taking a wake-hint source and
validated timeout/minimum-delay/budget settings. Existing entry points retain
configured polling. Consult hints after successful no-active-queue or rate-blocked outcomes, and at
the runner's existing configured pause after its maximum consecutive `Continue`
results. Earlier continuations still resume promptly without hint reads. A scan
budget result never establishes idle or completeness. At that existing bounded
yield a hint can only shorten the same configured pause, never lengthen it. Claims,
authority/capacity errors and failed dispatch do not consult hints. Hint reads are
outside the local dispatch mutex and all writer transactions. They cannot create
a claim backlog or execute handlers.

Keep the originally scheduled polling deadline as an upper bound, including
hint-read time. Time out the hint read within the smaller of its configured
budget and remaining polling interval. Missing/error/timeout/incomplete/malformed
results retain that deadline. Convert a valid database duration (hint minus its
observation) to a local monotonic timer, never compare database and local wall
clocks. Apply an explicit positive minimum delay to avoid a due-hint busy loop,
without extending the original polling deadline. Observe shutdown during reads
and sleeps. Every subsequent attempt repeats the existing fenced acquisition,
preparation, claim and start checks. Stale/early hints only cause extra checks;
late hints never postpone the normal polling deadline.

This introduces no default sleep/scan values, notifications, Redis connection,
HTTP authority or cached scheduling decisions. Redis projections/rebuild remain
a separate required package. An application clock interface cannot replace
PostgreSQL time for durable decisions; this package needs only database-relative
durations and monotonic local waits.

## Acceptance checklist

- [x] Public object-safe hint port and external-consumer contract checks.
- [x] PostgreSQL bounded single-snapshot read, blockers/rates/deadline/sample
  semantics, lookahead, missing/empty and read-only preservation tests.
- [x] Runner hint timing, original polling cap, floor, timeout/error/malformed
  fallback, shutdown and continuation regressions.
- [x] Pool integration preserves dispatch serialization and worker concurrency.
- [x] Operations guidance, workspace checks and milestone evidence.

## Consequences

Hints can reduce time to the next authoritative check without suppressing polling
or changing strict WDRR. They add one bounded read only when explicitly enabled.
Finite functional fixtures do not select deployment budgets or establish latency
SLOs. Load execution remains deferred under [0094](0094-main-implementation-before-load-validation.md).

Related: [eligibility diagnostics](0079-bounded-partition-eligibility-diagnostics.md),
[runner](0046-sequential-partition-runner.md),
[active design](0002-wdrr-scheduler-design.md).

## Current implementation evidence

Core exposes the object-safe bounded hint port with an external-consumer check.
PostgreSQL inspection reuses the eligibility statement and shared blocker decoder.
Its fixtures cover pending/retry readiness, all shared scopes, explicit policy
versions versus initial mismatches, max time gates then minimum head opportunity,
deadline equality, held/paused/capacity/cancelled/expired/leased inputs, draining,
corrupt lookahead versus prefix, missing/empty and read-only observations while
writer rows are locked. Full stored snapshots remain unchanged by reads. Fixture
lease/corruption edits are diagnostic inputs, not execution or mutation APIs.
The runner now exposes an explicit hint entry point. Seven paused-clock unit
cases cover relative timing, floor/read time, original deadline, fallback,
timeout, shutdown/closed channels and false stop updates. Public runner tests
exercise eligible versus authority/capacity/error paths, earlier prompt scans,
configured continuation yields, legacy polling and pre-dispatch validation. A
real PostgreSQL future retry FIFO completes through the hint-enabled runner.
The pool now exposes the same opt-in source/settings, validates every lane before
starting any work, and retains the existing supervisor/drain behavior. A stalled
hint read does not retain the dispatch mutex: a sibling dispatch proceeds at the
same monotonic instant. Real PostgreSQL cases retain FIFO/capacity/worker waves
and completion-error sibling drain through both old and hint-enabled entry points.
Legacy entry points retain polling.

## Continuation-yield refinement

The first real runner integration fixture showed that a future retry-only FIFO
returns bounded `Continue` visits rather than `NoActiveQueue`. Restricting reads
to the latter would leave that required future-head advice unused. Allow a hint
only at the runner's already configured consecutive-continuation pause. This
preserves prompt earlier scans, the original pause deadline, strict cursor order
and PostgreSQL authority; it changes no fairness or eligibility guarantee.

The [operations procedure](operations/recover-workers.md#optional-bounded-wake-advice)
and compiled public example cover source/settings wiring, pool-wide validation,
query budgets, deadline/floor semantics, fallback, shutdown and preserved durable
authority. This completes 0103, not Redis projection/rebuild, remaining main
implementation or deferred deployment/load acceptance.
