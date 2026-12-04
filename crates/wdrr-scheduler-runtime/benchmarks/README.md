# Durable dispatch validation and synthetic baseline

Decision [0085](../../../docs/0085-durable-dispatch-validation.md) validates
committed claims and durable state using real PostgreSQL adapters plus an
independent finite-FIFO arithmetic oracle. It adds no production scheduler mode,
worker-pool API or service-level default.

Run all ten checks with fresh PostgreSQL fixtures:

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  -- --include-ignored --nocapture --test-threads=1
```

The fixture starts PostgreSQL 17 containers and records the actual server version.
For a dedicated external `WDRR_TEST_DATABASE_URL`, run each database test against
its own fresh database; no test deletes existing tables to reset state. The
ordinary ignored suite can run these tests with existing fixture isolation.

## Model comparison

| Case | Queue weights | Repeating per-queue cost patterns |
| --- | --- | --- |
| 0 | 2, 1 | [1], [1] |
| 1 | 1, 1 | [3], [1] |
| 2 | 3, 2, 1 | [1, 3], [2, 1], [4, 1] |

Each case runs scan budgets one and four with a fresh partition. Base quantum is
one and deficit cap is twelve. The oracle uses ordinary arithmetic and finite
cost FIFOs; it calls neither WdrCredit nor SQL selection helpers. Hand-checked
weighted and over-cost prefixes separately validate its initial behavior.
Admission creates each queue/FIFO, and the audited weight adapter configures it.
Each claim commits attempt start and successful completion before the next claim.

Every job ID, cost and per-user sequence must match the oracle. After each
completion, queue identity, pending count, head, deficit and funded phase must
match the model. Stored partition/global counters are independently compared with
active jobs. Terminal job and outbox counts must match, and an exhausted fixture
must return NoActiveQueue. A scan-budget exhaustion must continue, not report idle.

The default is 12 jobs per queue (168 completed jobs across the matrix). Set
`WDRR_DISPATCH_VALIDATION_JOBS_PER_QUEUE` to 4–128; a 120-second guard bounds the
whole matrix including setup and assertions. The larger captured profile uses 48
jobs per queue (672 completions):

```sh
env -u WDRR_TEST_DATABASE_URL WDRR_DISPATCH_VALIDATION_JOBS_PER_QUEUE=48 \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  durable_weighted_claims_match_oracle_across_costs_and_scan_budgets \
  -- --ignored --nocapture
```

These finite queues eventually drain, so whole-run job totals do not establish
long-run weighted share. The exact prefix/model comparison applies to the current
eligible backlog, and cost units must not be confused with equal job counts.

## Integrated blockers, authority and rates

A separate test creates a future retry through real attempt start/retry and uses
an audited queue hold. Held, retrying and leased heads cannot hide a ready user.
Blocked passes preserve existing queue state without minting missed credit. After
hold release, a leased head retains two earned deficit units while ending its
visit; the future retry keeps one. A saturated provider refuses another candidate
without debiting or repeatedly funding its prepared credit. Declining an unstarted
lease releases capacity, after which the prepared ready candidate progresses.

Two distinct coordinators race through actual dispatch. At most one claim may be
returned/stored; a losing acquisition can briefly make its peer's preparation or
claim return PartitionUnavailable. Bounded retry by the recorded owner supplies
progress. This test does not demand an immediate winner under partition locks.
An explicit coordinator-expiry fixture step then enables takeover. Old scheduling
authority is rejected while an existing started job completes under its current
job token. Releasing capacity does not bypass the durable provider start slot.

The cross-provider test claims one job in each of two provider partitions, then
races attempt-start authorization for the same tenant-scoped user. Exactly one
start marker may commit. The losing claim has no attempt/provider-slot charge and
uses normal prestart decline/refund; the winner completes. Shared-rate row,
remaining FIFO state and all counters must agree. No real provider calls occur.

## Measurement boundaries

`durable_dispatch` lines contain synthetic numeric observations and the actual
PostgreSQL version. Quantiles use nearest rank. Distinguish:

- `dispatch_opportunity`: every coordinator/preparation/claim call, including
  Continue results.
- `claimed_opportunity`: only the successful call, excluding preceding
  continuation calls.
- `claim_search`: all calls needed for the next committed claim, including
  continuations and token generation.
- `attempt_start` and `completion`: their actual durable adapter calls.
- `workflow_us`: the whole dispatch/start/completion loop, including per-claim
  oracle and database invariant checks, excluding admission/weight setup and final
  empty/outbox checks.

One ready worker ID is reused sequentially; user/provider intervals in the model
matrix are one microsecond and concurrency/unstarted ceilings are two. These are
fixture settings, not production defaults. The integrated rate scenarios instead
use an hour-long slot so correctness does not depend on short sleeps. Counter
recounts are verification queries, not part of the scheduling hot path.

The [default capture](dispatch-default-pg17.txt) and
[larger capture](dispatch-larger-pg17.txt) were produced on a shared development
host using PostgreSQL 17.11, default container configuration and warm-up through
fixture setup. Cases run in fixed order in one database, not isolated performance
trials. Small-ring latency includes pool/transaction work and instrumentation;
individual database lock waits are not attributed. Captures do not establish
production throughput, provider-start slot utilization, continuous eligibility,
concurrent handler scaling, fairness bounds for blocked users, or exactly-once
external execution. Representative sparse/dense populations, sustained workloads,
approved SLOs and deployment failover remain Milestone 7 acceptance work.

## Seeded inputs and overlapping workers

Generated cases reuse the same independent oracle and durable assertions with
unequal FIFO lengths. Each has two or three queues, weights 1–3, costs 1–4 and
4–12 jobs per queue. A deterministic xorshift generator prints the root seed,
case seed, weights and complete cost FIFOs before execution. Scan budgets cycle
through 1–4. This is bounded generated coverage, without automatic shrinking.

```sh
env -u WDRR_TEST_DATABASE_URL WDRR_DISPATCH_GENERATED_CASES=16 \
  WDRR_DISPATCH_GENERATED_SEED=98765 \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  generated_durable_cases -- --ignored --nocapture
```

The default is eight cases and seed 24301; case count accepts 1–32 and seed accepts
a positive u64. A 180-second guard includes setup. The [default capture](dispatch-generated-pg17.txt)
records 145 completions; the [second-seed capture](dispatch-generated-larger-pg17.txt)
records 16 cases and 293 completions. Reproduce failures using the printed root
seed and a count that includes the failing case.

The overlapping-worker test runs real ClaimWorker futures with distinct worker
identities and channel-gated synthetic handlers. Two completion permutations each
complete seven jobs across four users, reaching three simultaneous handlers.
While two earlier handlers remain gated, another ready user starts and completes.
Assertions cover one lease per user, FIFO heads, capacity refusal, exact counters,
attempt counts and one terminal outbox intent per job.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  overlapping_workers -- --ignored --nocapture
```

The [worker capture](dispatch-overlapping-workers-pg17.txt) records both controlled
completion orders. Fixture budgets are handler 30 seconds, lease 60 seconds,
maximum lease 120 seconds and handoff 5 seconds; the whole test is bounded by
120 seconds. Channels control handler readiness without sleeps or provider calls.
Leased users change eligibility, so this schedule does not assert the sequential
oracle's weighted prefix. These checks validate overlapping lifecycle behavior;
they establish no production worker-pool API, throughput or fairness SLO.

## Larger draining rings

A bounded scenario compares 8- and 32-user rings against the independent oracle
under scan budgets one and four. Weights cycle 1–3 and costs cycle 1–4. Three
quarters of users have one job; the rest have eight jobs. Both budgets must
produce identical claim traces, with exact FIFO, credit and counters after every
completion. The oracle and dispatch search bounds scale with queue cardinality;
maximum head cost four and minimum weight one bound funding rounds.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  larger_draining -- --ignored --nocapture
```

The whole scenario has a 180-second guard and 220 completions across four fresh
partitions. After all one-job users drain, the 8-user profile still completes 11
jobs and the 32-user profile completes 39 jobs. This verifies progress through
sparser eligible demand as the original population drains. The
[capture](dispatch-draining-rings-pg17.txt) reports synthetic observations;
`compared_budget=false` marks the baseline trace and `true` marks a successful
comparison against it. No new admission arrives during the scenario, and these
small bounded populations do not establish sustained load, deployment-scale
sparse traversal, production throughput or fairness SLOs.

## Empty-queue reactivation

A controlled refill scenario drains and reactivates the same three users through
real admission for three waves, under scan budgets one and four. Each wave has
four jobs per user with mixed costs and weights 3, 2, 1. New job IDs preserve
admission idempotency while durable FIFO sequences continue across waves.
Only the first wave configures weights; later waves perform admission alone.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  drained_queues -- --ignored --nocapture
```

The 120-second bounded scenario completes 72 jobs across two partitions. Each
wave matches a fresh independent oracle for job identity, cost, head sequence,
credit and funded phase after each completion. Recounts verify counters, drained
queues retain their weights with zero credit and no head, and cumulative terminal
job/outbox counts match. Full traces agree across scan budgets. The
[PostgreSQL capture](dispatch-reactivation-pg17.txt) records each drained wave.
This validates sequential refill, without concurrent admission, new-user churn,
sustained throughput or deployment fairness claims.

## Concurrent admission with active workers

A bounded channel-gated scenario runs with scan budgets one and four. It first
drains one user through ClaimWorker, then holds two started handlers. Three
admission futures append two jobs behind a leased head, introduce a new user,
and refill the drained user while a released worker completes concurrently.
The test does not require a particular transaction lock acquisition order.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  concurrent_admission -- --ignored --nocapture
```

Both new and reactivated users start while the original leased head stays gated,
reaching three simultaneous handlers. Reversed completion order and subsequent
claims verify per-user FIFO, continued durable sequences, exact queue/partition/
global counters, bounded reservations, and final empty credit reset. Every one
of nine jobs per budget must succeed in one attempt with one outbox intent.
Sixteen saturated dispatch opportunities must return no additional claim; with
all heads leased, bounded scans can return Continue rather than a capacity
refusal. The entire scenario has a 120-second guard.

The [PostgreSQL capture](dispatch-concurrent-admission-pg17.txt) records eighteen
completions. Channels prove handler/admission overlap and concurrent futures
exercise admission/completion serialization, without forcing both lock acquisition
orders. No exact weighted trace is asserted as eligibility changes. This is
controlled lifecycle validation, without sustained producers, throughput/latency
measurements, production fairness bounds, or deployment acceptance.

## Same-queue final completion and admission

The same-queue scenario repeats three successor admissions per partition under
three schedules: admission before final completion, completion before admission,
and concurrent polling of admission and real ClaimWorker completion. Ordered
controls explicitly cover both boundary states; the concurrent case does not
force either transaction to acquire the writer locks first. An unrelated user's
started handler remains gated throughout all three boundaries.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test durable_dispatch_postgres \
  same_queue_admission -- --ignored --nocapture
```

Scan budgets one and four each run all three schedules, completing thirty jobs
in six fresh partitions. Every successor must be the next durable FIFO head and
actually enter its handler before the next boundary. Assertions check allocated
sequences, retained weight three, exact queue/partition/global counters, one lease
per user, empty credit reset and one successful attempt/outbox intent per job.
The completion-first control also checks the intervening empty queue. The whole
test has a 120-second guard.

The [PostgreSQL capture](dispatch-same-queue-completion-pg17.txt) records these
bounded synthetic results. This exercises correctness at the empty-queue boundary,
without measuring sustained throughput or establishing production fairness/SLOs.

## Bounded producer/worker workload

The [load fixture](dispatch_load.md) extends controlled boundary cases with finite
concurrent producers, a durable dispatch lane, bounded delayed ClaimWorker
futures, sparse/dense active populations and sampled committed invariants. It
records operation latency, pool occupancy and PostgreSQL lock observations with
calibration and explicit sampling limits. Repeated trials alternate sparse/dense
order and retain separate distributions; baseline and constrained configurations
extend the legacy default/larger captures. Registered-population comparisons
keep active demand fixed, check full inactive queue snapshots and report setup
time separately. All remain synthetic evidence rather than production throughput
or fairness acceptance.

## Concurrent resilience drills

The [resilience fixture notes](concurrent_resilience.md) describe bounded worker
future loss, coordinator takeover and scoped admission/completion writer
connection termination while
admissions and real ClaimWorker futures run. Numeric captures verify fencing,
lease-safe retry and durable accounting; they do not measure throughput or prove
deployment failover/ambiguous-commit safety.
