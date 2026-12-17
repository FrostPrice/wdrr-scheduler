# Verification guide

Choose checks that exercise the changed behavior. Use synthetic fixtures and record
what ran, what could not run, and the remaining gaps.

## Workspace checks

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo nextest run --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

To include PostgreSQL tests, start Docker and run
`cargo nextest run --workspace --all-targets --run-ignored all --test-threads 4`.
The concurrency bound limits simultaneous test containers. Nextest does not
run doctests, so run `cargo test --workspace --doc` separately. If nextest is
unavailable, use `cargo test --workspace --all-targets` for the ordinary suite
and `cargo test --workspace --all-targets -- --include-ignored --test-threads=4`
for the full default-feature suite. For a local pass that defers load execution,
apply the exclusions under [deferred load](#deferred-load-and-production-acceptance).

Run the targeted commands below for the areas your change affects. In the
`devenv` environment, prefix commands with `devenv shell --`. Report missing
tools such as Clippy when recording coverage.

### Hosted CI

The [Rust workflow](../workflows/rust.yml) runs on manual dispatch. It checks
formatting, compilation, workspace tests including ignored PostgreSQL cases,
the committed OpenAPI snapshot, doctests, and Clippy. Feature-specific steps
cover runtime tracing, runtime telemetry, and Redis. Standalone library
checks cover runtime, cache, and management without dev-dependency feature
unification. Run the relevant checks locally and dispatch hosted verification
when needed before a merge.

The operator console job follows the
[console checks](../../examples/operator-console/README.md#frontend-development).
It generates TypeScript types from the committed management OpenAPI artifact,
checks React hooks and unit tests, and serves the production bundle through the
Node.js launcher. Its Chromium suite uses the PostgreSQL-backed `smoke_server`
with synthetic fixture credentials and ephemeral loopback ports.

The workspace job has a 30-minute timeout. Each application-reference job has
15 minutes. Use hosted step timings before changing runner parallelism or these
budgets. The workflow uses stable Rust and caches downloads and compiled
artifacts, saving on successful runs on `main`. The `v1-rust-compact` cache
namespace uses `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, and
`CARGO_INCREMENTAL=0` to limit disk use while retaining assertions and overflow
checks. Change the prefix when deliberately invalidating the namespace. Disk
reports run even after a failure. Measure cache performance on hosted runs.

## Database fixtures

The shared [PostgreSQL fixture](../../crates/wdrr-scheduler-postgres/tests/support/postgres.rs)
starts a disposable PostgreSQL 17 container through Testcontainers. To use a
local server, set `WDRR_TEST_DATABASE_URL` to a fresh dedicated database.
The fixture ignores ambient `DATABASE_URL`. When using an explicit URL, run
each test against a separate fresh database wherever tests persist rows or
change schema. Use separate containers to run those cases together. The
`postgres_integration` fixture check uses a temporary table and rolls back its
insert. New database tests should use the shared fixture with isolated schema or
data. When an explicit URL points at one database, opening another pool in
the same test reuses that database. Split scenarios that seed the same keys
into independently runnable tests. For migrations, also follow the
[migration guide](migrations.md).

For a suite on a temporary PostgreSQL 17 cluster, the shared PostgreSQL
fixture accepts `WDRR_TEST_DISPOSABLE_CLUSTER_URL` pointing at its admin database.
It creates a fresh database per fixture, including for tests with multiple
fixtures. This requires CREATEDB and takes precedence over the single database
URL. Use only an isolated disposable cluster and discard it after the run.
The databases accumulate until the cluster is discarded. If temporary space
is limited, use nextest's `--partition slice:1/2` and `--partition slice:2/2`
with the same filters, discarding each cluster before starting the next.
Separate reporting-store and cache fixtures still use their own connections.
PostgreSQL activity and lock views cover the whole cluster. Use
`wait_for_lock_waiter` on the blocking connection or restrict observations
to the fixture database with `current_database()`.

For Docker-backed runs, replace `PACKAGE` and `BINARY` with the crate and ignored
test binary from the relevant section:

```sh
cargo nextest run -p PACKAGE --test BINARY --run-ignored only --test-threads 4
cargo test -p PACKAGE --test BINARY -- --ignored --test-threads=4
```

When using a dedicated URL, select one case and set the thread count to one.
Follow any tighter concurrency,
role, feature, or multi-store requirements listed with the suite.

## Evidence by change type

| Change | Evidence needed |
| --- | --- |
| Pure WDRR logic or policy | Deterministic reference-model scenarios and property checks for share, mixed costs, cursor/deficit persistence, sleeping queues, bounded scans, and progress past a blocked user |
| PostgreSQL admission or claim | Real PostgreSQL integration tests for uniqueness, FIFO, quotas, lock order, concurrent replicas, rate, and fencing |
| Worker/lifecycle transition | Attempt-start rate authorization across replicas and user scopes; failure injection before and after its commit; duplicate completion, lease takeover, expiry/cancel races and outbox failure; quarantine/release only if implemented |
| Claim-to-attempt handoff | Race unstarted lease expiry with worker start, verify once-only permit release and WDRR credit recovery, exercise user-rate changes across providers, and measure bounded interference from a stalled worker; compare claim order with actual network starts |
| Redis cache or notification | Stale, lost, and unavailable cache paths with PostgreSQL-only progress |
| Administrative API | Authorization, audited mutations, idempotency, and inspection of a stuck queue |
| Performance or deployment | Representative sparse/dense active queues, provider-start slot utilization and gaps under eligible demand, claim latency, lock waits, database I/O, vacuum, and rolling replica loss; distinguish attempt markers from actual network starts |

Avoid assertions that merely restate the implementation. Use tests to prove
observable invariants and failure behavior. Keep fixtures synthetic and safe
for a public repository. Record the checks run and any remaining gap in the
change summary.

For documentation-only changes, check local links, headings, code fences,
and references against the current tree. Readability and consistency matter
more than running a Rust test unrelated to the change.

## Core contracts

The `crates/wdrr-scheduler-core/tests/wdrr_reference.rs` ring covers queue-local
transitions and bounded scan continuation in memory. Use PostgreSQL tests for
durable cursor persistence, FIFO locks, rate authorization, and crash recovery.

For public API changes, keep
`crates/wdrr-scheduler-core/tests/public_api.rs` compiling and extend it when
an application-facing composition path changes. This test uses only the
core crate's exports; unit tests inside the member crates may exercise
private details.

## PostgreSQL

Use the `wdrr-scheduler-postgres` crate for durable adapter and migration checks.

### Fixture, schema, admission, and dispatch

- `postgres_integration` verifies fixture rollback.
- `schema_postgres` checks migrations, safe DDL replay, and a capacity constraint.
- `admission_postgres` checks concurrent retries, FIFO, pending quotas,
  the inspection year range and expiry while waiting for a queue lock.
  Gate SQLx cleanup after expiry and use `FOR UPDATE NOWAIT` on capacity,
  partition and queue together. Confirm the original quotas and sequence.
- `provisioning_postgres` and `capacity_postgres` check partition and capacity creation,
  including concurrent create-only retries, conflicts, and audit. Reject
  unusable initial rate intervals across all user scopes and check that a
  corrected request can create the same partition with a single audit row.
- `audit_scope_postgres` checks upgrade from the original schema and SQL replay.
- `inspection_postgres` checks bounded keyset pages, queue-head reads, and a terminal-head inconsistency.

Use `coordinator_postgres` for acquisition, expiry, renewal, fencing,
preserving a longer live lease on a one-microsecond request and rejecting
unexportable or overflowing expiries. Force expiry between the locked
time sample and the update. Check that renewal refuses, acquisition
increments the fence once, and generation exhaustion leaves the old
lease untouched.
Pause pool cleanup and probe the partition with `FOR UPDATE NOWAIT` after
invalid expiries, conflicting acquisitions and stale renewals. Verify
owner, fence and expiry are unchanged. With an explicit URL, run each
case against a separate fresh database.
Use `ring_postgres` for bounded preparation, cursor/credit persistence, stale
fences, and rollback on lease expiry. Hold queue and job locks across the
claim-window boundary and verify that neither pending nor retry heads earn
credit. Also hold a future retry across readiness, committing a new tenant
slot or updating an existing namespace slot before the retry is due. Verify
zero credit with both default and repeatable-read pools and unchanged session
isolation. For a rate-blocked user, hold the job lock while preparing
the next ready user. Cover both a started lease and an unleased retry.
Verify that preparation finishes before the lock is released, preserves
residual credit and clears visit funding. Rerun the query-plan fixture
for ring query or index changes.
Use `claim_postgres` to verify that preparation and claim refuse a stored
head that skips earlier pending or leased work. Repair a skipped head with
a later lease outstanding and check that no second lease is granted.
Race two handoff reapers, check once-only release with no transferred credit
and claim the restored head. Separately, set the maximum lifetime to
`i64::MAX` microseconds. Test a shorter initial lease and one at that same
limit. Check both stored expiries against the business deadline.
In `completion_postgres` cover a displaced
handoff, stale decline, live success and retry, expired retry and terminal
recovery. Cancel the earlier job after full queue repair and expire it
after head-only repair. Verify that the old handoff remains unable to
start. Both decline and reaping must truncate the full cost. A new claim
can still receive its own refund. With two pending jobs before a third
leased job and a stored count of two, verify that preflight, completion and
immediate cancellation reject the undercount. Repair the count, verify
that the lease is intact and retry completion or cancellation. Check
the two remaining jobs in FIFO order, counters and outbox.
Pause pool cleanup to probe locks after an inconsistent count blocks
live retry, completion, expired retry and terminal recovery.
Use `schema_postgres` to verify the unique partial FIFO lease index and the
[upgrade procedure](../../docs/operations/recover-workers.md#duplicate-fifo-leases-before-upgrade).
Seed two distinct tokens on the preceding schema. Check refusal with a
non-unique namesake and an invalid index from a failed concurrent build.
After SQLx records the migration, test a missing index and indexes with
the wrong table, key list or predicate. Check replay after restoring
the expected definition. Also check a single handoff on a skipped head
before index creation and one started lease after index creation. Verify
that refusal preserves tokens, counters and migration history. Install
the additive marker and require a complete bounded repair
before recovery when the head or count contradicts the known active jobs.
Drain via fenced recovery and replay the upgrade. Check the displacement
backfill after the restored head leaves and verify the constraint definition.
Exercise an unrelated check with the same name, an unvalidated check, a
preinstalled valid check with a missing backfill and a recorded migration
with incompatible column defaults or nullability. Replay both handoff
files together. Confirm that an older claim's repair and a count-only
repair leave the current handoff unchanged.

Block a second migration while installing the FIFO lease index and verify
that it waits for the SQLx advisory lock before checking the schema.
Verify a second session can acquire the lock after success, refusal and
cancellation. Test an empty history and a missing jobs table after upgrade.
Use two installations to verify that a fallback table, a shadowed ledger
or an entire installation later on the search path cannot satisfy preflight.
Use `head_repair_postgres` to check rollback of both head and marker on
audit insertion failure.

Use `attempt_start_postgres` for marker and provider/shared-user rate
serialization, prompt decline, once-only release, expired-handoff recovery,
concurrent reapers, and late-worker refusal. Check post-start renewal against
the persisted maximum, early repeats, stale tokens, and expired leases.
In `worker_retry_postgres`, verify an unchanged renewal releases the job
before returning and a late renewal skips a locked retry. Run
the claim test separately when persisted lease fields change and the schema
test for migrations.

The ring preparation regression `rejected_preparation_releases_partition_lock_before_returning`
pauses SQLx pool-release cleanup with an `after_release` gate. An independent
`FOR UPDATE NOWAIT` probe must acquire the partition immediately after normal
stale-owner/fence/expiry, mid-walk expiry or paused-mode refusal. Probe the
partition, queue and first job together after refusing a mismatched or
missing FIFO head. Use the same gate and probe in `claim_postgres` after a
stale candidate and in `completion_postgres` after a stale start and a
losing decline. Each must await rollback before returning so the next
dispatch can acquire these locks immediately. For cancellation and
individual expiry, probe global capacity together with the partition,
queue and job after replays, refusals and an oversized event.

Run `durable_dispatch_postgres` for turn boundaries across arrivals and takeover,
reactivation order, blocked lap bounds, terminal FIFO gaps, shared-slot races
and near-deadline skips. For matching and conflicting tenant and namespace
defaults, commit a peer's first start while the claimant waits on the FIFO
head. Hold the lock past the initial handoff window, then verify preserved
credit, no reservation and immediate service for the next user.

In `dispatch_retry_postgres`, confirm the claim is waiting on the rate
writer before opening or delaying the slot, or letting the coordinator
expire. For a newly created row, probe that the partition remains locked
and both FIFO locks are available during that wait. Verify the updated
policy and fresh time without consuming transaction retry jitter. Repeat
the missing-row race with `REPEATABLE READ` and `SERIALIZABLE` pool defaults.
Verify that the claim uses the new policy when eligible and advances the
cursor when blocked. Check the unchanged session default on the same backend.

Inject `40001` and `40P01` during persistence after rolling back to the
savepoint. Gate pool cleanup, pause at retry backoff and probe the partition,
rate, queue and job with `FOR UPDATE NOWAIT`. A second connection must be
able to commit exactly one lease or skip. Check lock release and unchanged
scheduling state after nonretryable errors and retry exhaustion.

With `WDRR_TEST_DATABASE_URL`, run each of the four `savepoint_` cases in
`dispatch_retry_postgres` against a fresh database. List the cases, then
replace `CASE` with one full test name per invocation.

```sh
cargo test -p wdrr-scheduler-postgres --test dispatch_retry_postgres -- --ignored --list savepoint_
cargo test -p wdrr-scheduler-postgres --test dispatch_retry_postgres -- --ignored --exact CASE --test-threads=1
```

Check cancellation before a conflicting claim and use `partition_runner`
to verify progress for the next user. Keep the
eligible version-one mismatch refusal and later policy override tests in
`attempt_start_postgres`. Delay each rate write and check that rejection
rolls back both charges and the attempt marker.

The [PostgreSQL query-plan fixture](../../crates/wdrr-scheduler-postgres/benchmarks/README.md)
uses synthetic sparse and dense queues for implemented admission and inspection
reads, plus a labeled candidate ring lookup. Run it against a disposable
database when changing those query shapes or indexes, and record the database
version, plan nodes, filtered rows, and buffer counts. It does not replace a
representative load profile or contention measurements.

### Lifecycle and delivery

- Run `completion_postgres` for fenced successful completion, FIFO and counter
  updates, concurrent idempotency, outbox rollback, and deadline/cancellation
  guards. It also checks terminal failure, concurrent repeats, cross-outcome
  rejection, and its outbox. After retry recovery and a successful second
  attempt, expect `StaleLease` for the first attempt and the original receipt
  for the second.
- Run `outbox_dispatch_postgres` for publisher failure and retry after claim
  expiry, durable acknowledgement, publication outside the claim transaction,
  expiry during a lock-only wait, and stale-claim takeover. Already stale
  receipts must return `LeaseLost` even with the delivery locked elsewhere.
  Race publisher entry against dispatch completion and a bounded timeout.
  Check early idle and error returns and abort a stalled task.
  The schema test checks safe replay and the outbox claim columns.
- Run `expiry_postgres` for bounded due-job discovery, head and non-head FIFO
  transitions, exact counters, leased-job exclusion, concurrent reapers, and
  outbox rollback. It also covers application-issued single-job expiry, caller
  audit identity, duplicate delivery lookup, early and leased-job refusal,
  partition isolation, bounded batches, cross-command races, and retry after
  partially committed partition passes.
- Run `started_lease_recovery_postgres` for concurrent started-lease recovery,
  FIFO and counter preservation, and exhausted-budget exclusion.
- Use `insufficient_window_postgres` for the deadline boundary, competing
  reapers, exact FIFO and counters, outbox, and rollback on publication failure.
  Rerun started-lease and exhausted-lease recovery tests when changing the
  shared terminal path. At the maximum signed microsecond delay, verify
  started retry is ineligible, insufficient-window recovery terminalizes
  once, and `retry_postgres` reports the live retry deadline outcome.
- Use `exhausted_lease_recovery_postgres` for concurrent terminal recovery,
  exact FIFO and counters, one outbox event, body-size rejection, and rollback
  on outbox failure.
- Use `leased_expiry_postgres` for started and unstarted deadline expiry,
  active-lease exclusion, exact reservations, concurrent reapers, and rollback
  on outbox failure. Rerun exhausted-lease recovery tests when changing their
  shared terminal transaction.
- Use `cancellation_postgres` for non-head and head FIFO behavior, concurrent
  idempotency, prompt unstarted lease cancellation, started lease request
  persistence, exact counters, audit, and outbox rollback.
- Run the started cancellation and confirmed-success tests in
  `completion_postgres` against separate fresh databases for lease fencing,
  idempotent acknowledgement, exact counters, event-size rollback, and success
  precedence.
- Use `leased_cancellation_recovery_postgres` for the command-to-reaper path,
  active lease exclusion, started and unstarted permit release, competing
  reapers, outbox rollback, and exact counters. Rerun leased expiry and
  exhausted-lease tests when changing their shared terminal transaction.
- Run `retry_postgres` for concurrent worker retry, exact permit release,
  preserved FIFO position, and pending counters.

Under 0083, quarantine/successor release remains optional, but retention/cleanup
is required; 0084 implements bounded payload scrubbing. Verify bounded batches,
eligibility/windows, and protection of active/leased jobs, unpublished events,
idempotency horizons, and audit/reconciliation/history relationships. Retain
verification of supported cancellation/expiry, queue hold/release, fencing, and
outbox. A docs-only scope correction needs link/diff checks, not Rust test reruns.

Decision 0084 adds core retention public-contract tests, PostgreSQL
`retention_postgres` tests (run with ignored tests enabled), and runtime
`retention_runner` tests. Verify migration upgrade/backfill/replay/catalog shape,
independent windows, bounded locked/unpublished prefixes, keyset precision,
and revisits during continuous arrivals. Check both content classes at
PostgreSQL's first finite cutoff and one microsecond below it. Probe
invalid dates with a closed pool to verify refusal before acquisition.
Verify all supported terminal states, active/leased/sidelined protection, live publication
claims, unchanged scheduling/history metadata, admission conflicts/retries after
inline/reference scrubbing, repeat lifecycle results, concurrent once-only audits,
audit-failure rollback, dropped-pass rollback/replay, runtime cursor alternation,
timeout replay and shutdown. Run existing admission, lifecycle, publication,
inspection and recovery tests for shared-schema regressions. HTTP contracts are
unchanged; generated artifact drift checks suffice without new live workflows.

### Reconciliation, inspection, and policy

Run `queue_hold_postgres` for idempotent hold and release, unchanged FIFO and
quota, ring exclusion and reentry, and audited actor, target, and reason.
Gate pool cleanup and probe partition and queue locks after missing-queue,
repeated hold and repeated release outcomes.
Run `reconciliation_postgres` for exact and incomplete counts,
head drift, count drift, missing and empty queues, and read-only behavior. It
also checks exact and incomplete partition pending, in-flight, and unstarted
counts, counter drift, and an absent partition.
It also checks global capacity absence, exact and incomplete counts, drift,
and read-only behavior across active jobs.
Run `head_repair_postgres` for exact head correction, unchanged
quotas, reset WDRR credit, idempotence, before/after audit, refusal on count
mismatch or budget exhaustion, recheck after a concurrent head change, and
rollback when audit insertion fails.
Run `counter_repair_postgres` for partition and global pending
repair, active-state and expired-lease counts, concurrent duplicate correction,
missing and empty scopes, budget and policy refusal, locked-writer recount,
unchanged jobs and user queues, audit values, and rollback on audit failure.
Run the schema test for the counter-audit migration, catalog shape, and replay.

Run `queue_repair_postgres` for atomic queue head/count repair, empty transitions, concurrent retries,
quota/budget refusal, audit rollback, and migration replay checks.

Run `policy_control_postgres` for partition pause/resume, admission and dispatch gates, retained claims,
started completion while paused, queue weight limits, serialized no-ops,
funded-credit preservation, policy revalidation after writer locks, and audit
rollback. Run `schema_postgres` for the before/after audit migration and replay.

Run `job_inspection_postgres` for lifecycle-state and FIFO metadata, expired started/unstarted leases,
delivery pagination and job isolation, publication/claim state precedence,
generation exhaustion, concurrent insertion between pages, sanitized invalid
state, and read-only transaction compatibility. Rerun `inspection_postgres`
and `outbox_dispatch_postgres` for regressions in shared inspection/publication
paths. The diagnostic query-plan fixture records the new access paths.

The `job_inspection_postgres` tests also cover global unpublished keyset pages,
timestamp ties and precision, continuation after publication, cross-job scope,
empty/published-only health, exact-budget completeness, partial readiness counts,
claim-generation precedence, future creation timestamps and read-only/error
behavior. Compare health with `outbox_dispatch_postgres` before and after a
future delivery becomes eligible. Run the outbox backlog
plan fixture when changing these query shapes; health aggregation must remain
after the candidate limit.

Run `queue_dispatch_postgres` for simultaneous queue/partition/head blockers, all three shared-rate key scopes,
interval mismatch, due versus future retries, leased-head preservation, absent
and empty queues, and read-only behavior. For a restored pending head with
a later expired lease and spare capacity, check the lease blocker, zero
eligible queues and no timed wake until recovery. Rerun `retry_postgres`, `ring_postgres`,
and `claim_postgres` for due retry resumption, future readiness revalidation,
fresh-token fencing, preserved counters, and the next authorized attempt count.

Run `provider_rate_schema_postgres` for legacy backfill, later null-anchor preservation, migration replay, audit
constraints, and compatibility-trigger shape/behavior. Run `provider_rate_postgres`
for repeated rate increases/decreases, retained anchors/slots, concurrent no-ops,
version/timestamp refusals, audit rollback, read-only inspection, legacy starts,
and downtime. Rerun `attempt_start_postgres` for atomic anchor persistence,
unchanged blocked/duplicate starts, and changed policy on an existing handoff.

Run `operational_control_schema_postgres` for upgrade from the original concurrency constraint, preservation of existing
reservations, DDL and migrator replay, catalog checks, and audit validation.
Run fresh migrations with `quote_all_identifiers` on and off. Lower the
ceiling below two existing reservations and use `retention_postgres` to
scrub both inline and reference payloads under each setting.
The `policy_control_postgres` suite also verifies drain admission blocking,
idempotent admission, pre-drain leases, retries and FIFO completion while
draining, paused-mode isolation, diagnostic agreement, and audit rollback.
It covers concurrency decreases below existing reservations, new-claim gating
until permits are released, versioned concurrent no-ops, read-only inspection,
locked-policy revalidation, invalid limits, version exhaustion, and rollback.
Rerun admission, ring, claim, attempt start, retry, queue dispatch inspection,
and runtime dispatch/partition-runner tests when changing these controls.

Run `unstarted_capacity_schema_postgres` for policy upgrade, live-count preservation, DDL/migrator replay, catalog shape,
and audit/version constraints. Run `unstarted_capacity_postgres` for serialized
setters, no-op, missing scopes, over-concurrency and busy-decrease refusals,
locked-policy revalidation, version overflow, audit rollback, read-only inspection,
and sanitized errors. Run `claim_capacity_postgres` for both caller/stored cap
orderings, shared counts across workers, unchanged prestart rate/attempt state,
existing handoff start/decline, and reducing the cap before concurrency without
refreshing the caller. Rerun existing claim, attempt-start, decline/recovery,
policy-control, and runtime dispatch/partition-runner tests for regressions.

Run `partition_health_postgres` for combined blockers, coordinator states, draining, retained over-ceiling
reservations, invalid metadata, read-only transactions, and nonblocking reads
while a normal writer holds the partition row. Run `active_queue_inspection_postgres`
for active-only keyset pages, held/leased/retry heads, lookahead and exact final
pages, missing/empty scopes, changing membership, sanitized corrupt returned
heads, valid pages before a corrupt lookahead, and read-only/nonlocking access.
Run `active_queue_schema_postgres` for the held-inclusive inspection index's
upgrade, row preservation, catalog predicate, and DDL/migrator replay. Rerun
existing inspection and queue-dispatch tests for shared decoding regressions.
Capture `benchmarks/partition_operations_plans.sql` when changing these query
shapes. Compare candidate limits, sparse/dense index access, and exact head
lookups against the stored evidence. Include missing and sparse ID/alias
matches, overlapping matches and cursor continuation. Verify that filtered
generic plans skip the unfiltered queue scan. Embedded SQL lives under
`src/inspection/sql/`.

Run `retry_wake_schema_postgres` for audit upgrade/replay, preserved retry metadata, scope/value constraints, and
finite decreasing timestamps. Run `retry_wake_postgres` for concurrent no-ops,
unchanged retry/counter/credit/rate state, missing/stale/non-retry/non-head refusals,
cancellation/deadline guards, lock revalidation, version bounds, audit rollback,
and deadline expiry during audit. Run `retry_wake_flow_postgres` for real scheduled
retries resuming through fenced claim/start, fresh tokens, FIFO preservation,
stale-command rejection after claim and later retry, terminal outbox/counters,
and held/paused behavior. Use inspected lifecycle versions: normal claims advance
them as well as retry transitions. Rerun existing retry, ring, claim, cancellation,
expiry, and runtime worker/partition-runner tests for regressions.

Run `scoped_job_inspection_postgres` for partition/user/job identity predicates before decoding, missing versus empty
history, exact/lookahead pages, corruption isolation, later delivery visibility,
read-only/nonlocking behavior, unchanged counters/audit, and sanitized failures.
Rerun `job_inspection_postgres` when changing the shared job/delivery decoders.
Capture `benchmarks/scoped_job_inspection_plans.sql` for scoped query changes;
compare job probes, scope misses, and deep job/version continuation with its
stored evidence. Scope witness and delivery metadata must share one statement.

Run the ignored `scoped_retry_wake_postgres` suite
for scope predicates before routing discovery and under writer locks, no foreign
version disclosure, wrong-scope lock isolation, mixed legacy/scoped idempotency,
held/paused preservation, ownership/version changes while waiting, and audit
rollback. Rerun `retry_wake_postgres` and `retry_wake_flow_postgres` for the shared
transaction's deadline checks, stale cycles, audit rollback, and real FIFO
resumption through fenced claim/start.

Decision 0103 adds `partition_wake_postgres` for bounded read-only advice. Verify
max(readiness/provider/user time) then min(head opportunities), all shared scopes,
retry heads, policy-version distinctions and deadline equality. Non-timed blockers
and incomplete prefixes must produce no time. A corrupt lookahead is not decoded;
the same row inside the prefix is an error. Missing and empty differ. Read-only
connections must observe without waiting on partition/queue/job writer row locks,
and full stored snapshots must remain unchanged. Fixture lease/drift inputs do
not authorize execution. Retain queue dispatch/eligibility regressions. Runtime
integration must separately prove its polling deadline cap and bounded fallback.

### Known-abort transaction retries

Decision 0090 adds PostgreSQL `admission_retry_postgres`. Enable its ignored tests
for injected `40001`/`40P01` success/exhaustion, nonretryable SQLSTATEs, legacy
construction, dropped backoff, policy/deadline revalidation and an actual engine
serialization conflict. The latter holds global capacity until two named
SERIALIZABLE transactions are observed waiting, then checks fresh retries and
exact committed counters/sequences. Trigger-generated deadlock SQLSTATE coverage
is not a real deadlock-cycle drill. Run the private classification unit test,
existing admission and retention binaries, the public wiring doctest and workspace
all-feature compilation/Clippy. No migration or HTTP artifacts change. Actual
network/unknown-commit recovery is not established by these tests.

Decision 0091 adds PostgreSQL `dispatch_retry_postgres`: ten ignored cases for
coordinator/ring/claim abort retry and exact rollback, exhaustion, nonretryable
errors, legacy construction, post-backoff takeover/hold/pause revalidation,
dropped preparation/claim futures and specific duplicate-token refusal. Fixture
triggers inject SQLSTATEs after credit/lease mutations but before commit; count
committed state separately from nontransactional fixture attempt sequences.
These dispatch fixtures do not manufacture an engine deadlock-cycle proof; the
shared loop's actual serialization conflict is in `admission_retry_postgres`.
Retain coordinator/ring/claim/capacity regressions plus runtime `dispatch_postgres`,
`durable_dispatch_postgres` and `partition_runner`. Run all-feature workspace
compilation/Clippy and formatting/links. No schema or HTTP artifacts change.

Decision 0092 adds nine ignored PostgreSQL `worker_retry_postgres` cases for
attempt-start, decline and renewal transaction retries. Snapshot original durable
state across exhaustion/nonretryable/legacy/drop cases; distinguish committed
marker/rate charges, bounded credit/refund/audit and stored lease maximum from
fixture-only attempt sequences. Backoff races cover holds, mode/rate changes,
handoff expiry, cancellation/start/release, and completion/lease expiry. Preserve
handoff <= lease expiry when simulating an expired lease in fixture SQL. Injected
SQLSTATEs are not real engine deadlock-cycle or network/unknown-commit drills.
Runtime `claim_worker` adds one configured-start scenario covering one handler
call after committed retry and zero calls on exhaustion. Retain all worker,
recovery/pool and direct attempt-start tests, plus admission/dispatch retry
regressions. Existing CI includes new ignored tests automatically; inspect its
hosted result separately. No schema or HTTP workflow artifacts change.

Decision 0093 adds six ignored PostgreSQL `outcome_retry_postgres` cases spanning
success/failure/started-cancellation receipts, exhaustion/nonretryable/legacy/domain
errors, full durable snapshots, cancellation/expiry/competing completion during
backoff, and live retry readiness/FIFO/quotas/rates/audit. Count fixture-only
nontransactional attempt sequences separately from committed state. Runtime
`claim_worker` adds configured completion and live-retry cases: one handler result
and one application delay selection must survive SQL retries/exhaustion. Retain
completion/retry/cancellation and shared-loop admission tests, plus worker,
recovery/pool and concurrent resilience response-loss drills. Run workspace
all-feature compilation/Clippy/doctests and formatting/links. Injected SQLSTATEs
and repository-port response suppression do not establish real engine-deadlock,
wire acknowledgement loss or deployment failover acceptance. No schema or HTTP
artifacts change.

Decision 0095 adds cancellation conflict cases to `cancellation_postgres`. Include
ignored tests for pending/retry/unstarted/started transitions, exact snapshots
after exhaustion/nonretryable/legacy/domain refusals, wrong scope, dropped backoff
and competing request/terminal receipt. Count fixture sequences separately from
committed outbox/audit and counters. These injected SQLSTATEs are not engine
deadlock-cycle or unknown-commit acceptance.

The 0095 expiry conflict cases in `expiry_postgres` cover scoped/single receipts,
rollback/exhaustion/legacy/domain/scope refusals and drop/lease/deadline/competing
terminal races. Both global and partition passes fault only the second discovered
candidate; inspect the first committed expiry during backoff and require it stays
unchanged after later exhaustion. Retain application expiry, recovery runner,
management lifecycle and shared retry regressions. Direct fixture marker/deadline
updates exercise revalidation, not production claim or deadline-extension APIs.

Decision 0096 adds `handoff_retry_postgres`: expired-only release, bounded credit
refund/reservations/version/audit, full rollback on exhaustion/nonretryable/legacy/
drop and revalidation of competing recovery, cancellation, marker/token/time state.
Inspect the retained first-candidate commit when a second exhausts. Fixture SQL
authority/time controls do not prove production start/claim authorization; retain
the existing recovery and attempt-start regressions.

Decision 0096 also adds `started_retry_postgres`: fresh readiness, exact snapshots
on exhaustion/nonretryable/legacy/domain/drop and changed token/cancellation/
lease/deadline windows. Its later-candidate exhaustion retains the first commit.
Run the existing started recovery binary plus recovery-runner regressions.

Decision 0096 adds `terminal_recovery_retry_postgres` for all four terminal
constructors, started/unstarted release, exhaustion/nonretryable/legacy/domain
snapshots, token/lease/reason races, drop and second-candidate failure preserving
the first terminal commit. Injected SQLSTATEs are not engine deadlock or unknown
wire-commit proof. Retain all direct recovery binaries and runtime drills.

Decision 0097 extends `outbox_dispatch_postgres` with separate claim/ack faults,
exact snapshots before claim or after committed claim, one publisher invocation,
exhaustion/nonretryable/legacy/domain behavior and dropped/expired/taken-over
claims. With a single database URL, give each retry, backoff and stale
acknowledgement case a separate fresh database. NOWAIT inside the probe
publisher verifies the claim lock is released.
Injected SQLSTATEs do not establish wire-commit loss or real deadlock cycles.

Decision 0097 extends `retention_postgres` for both content classes with second-
record abort/exhaustion proving whole-pass rollback, original audit identity,
removed bytes and continuation, admission replay, nonretryable/legacy/domain/drop
snapshots, competing maintenance, locked/new blockers and fresh database age cutoff.
Count fixture sequences separately from committed scrub audits. Run this functional
binary while dedicated `retention_load_postgres` stays deferred under 0094.

Decision 0098 adds `queue_control_retry_postgres` with live leased/FIFO/credit/rate
fixtures, one committed hold/release or increase/decrease audit, exact rollback
on exhaustion/nonretryable/legacy/drop, missing/over-maximum outcomes and competing
setters/current-maximum revalidation. Fixture sequence attempts are independent
of committed audit rows. Retain hold, policy and scheduling/management regressions.

Decision 0098 adds `mode_control_retry_postgres` for both pause/drain ports with
one current-state audit, live-work snapshots, exhaustion/nonretryable/legacy/drop
and competing mode changes. Cover draining refusal, paused stop-drain refusal,
enter-drain from paused and actual audited before/after values. Retain direct
policy/drain, scheduling and authenticated management tests; no HTTP drift changes.

Decision 0099 adds `provider_rate_retry_postgres`: retained anchor/slot, fresh
database-time bound, one version/audit, exact rollback on exhaustion/nonretryable/
legacy/domain/drop and competing setter/start/version-exhaustion races. The start
race calls the actual attempt-start adapter after fixture gates are made due;
verify its marker/rate state survives policy retry without another start.

Decision 0099 adds `provider_capacity_retry_postgres` for concurrency and unstarted
limits: one version/audit, reservations above a decreased ceiling, snapshots on
exhaustion/nonretryable/legacy/domain/drop, competing/cross-policy limits, new
usage and exhausted versions. Additional reservation rows are fixture controls,
not production claim authority. Retain direct cap/policy/claim/management regressions.

Decision 0100 extends `retry_wake_postgres` with scoped/unscoped known-abort retry,
fresh readiness under paused/held gates, exact rollback on exhaustion/nonretryable/
legacy/drop, scope/version/head/deadline controls and actual wake/claim/cancellation
races. Identity/ordinal fixture edits exercise guards, not supported mutation APIs.
Retain post-audit deadline rollback and scoped/flow/management regressions.

Decision 0100 adds `provisioning_retry_postgres` for partition/global creation: both
known-abort states, exact rollback on exhaustion/nonretryable/legacy/drop, actor
validation before closed-pool access, and matching/conflicting concurrent creators.
Matching repeats preserve actual admitted jobs, counters, pause and coordinator
state. Verify one target-scope creation audit and retain direct provisioning tests.

Decision 0101 adds `queue_repair_retry_postgres` for head-only and atomic queue
repair with exact audit/credit/live-work snapshots, exhaustion/nonretryable/legacy/
drop and budget/policy/count/allocator refusals. Competing repair plus real
admission must trigger fresh bounded recount; fixture drift edits exercise
corruption handling rather than supported FIFO/allocator mutation APIs.

Decision 0101 adds `counter_repair_retry_postgres` for partition/global corrections:
one correctly scoped audit, untouched jobs/other scopes, exact rollback on
exhaustion/nonretryable/legacy/drop, missing/incomplete/over-policy observations
and fresh membership after competing repair plus real admission. Policy/counter
corruption in fixtures does not imply a supported quota mutation API.

### Audit reporting source

0107 reporting foundation checks must preserve dependency-free core and redacted
record Debug, explicit byte/backfill/lease bounds and typed sink refusals. Real
schema fixtures cover fresh/repeated SQLx migration, explicit transactional DDL
replay, no historical bulk fill, preserved checkpoints/receipts, reverse commit
order, rolled-back capture and the actual pg_locks writer barrier. Verify a
repeatable-read transaction predating migration still captures a later insert.
The restricted-role test needs Docker or a CREATEROLE-capable dedicated test URL;
it must prove missing ledger grants roll back audit, INSERT/SELECT(audit_id) allow
capture, and receipt UPDATE is not granted. Exercise representative existing
provisioning/shared-rate/terminal/retention writers after schema changes; these
checks cover the reporting foundation. Run the delivery and runtime suites for
claim/ack, sink replay, and orchestration.

The reporting writer fixtures additionally verify same-binding concurrency,
source/destination conflict refusals, exact actor/reason audit and capture,
unconfigured/empty-history behavior, bounded lookahead and concurrent checkpoint
passes, unchanged scheduling data, and existing receipt preservation. Inject
40001/40P01 at audit/checkpoint writes to prove complete rollback/retry; unique
violations and legacy single-attempt construction must not retry. These fixtures
model an already frozen history; actual migration behavior stays in schema tests.

Legacy audit-rollback fixtures must preserve the reporting foreign key and capture
trigger. Use the shared PostgreSQL fixture's `reject_audit_inserts` fault instead
of dropping `scheduler_audit`: table removal fails before the command under test
once reporting is installed. Keep the original command-error and unchanged-state
assertions; this helper models a refused audit write, not a missing database.

Reporting delivery fixtures verify identity refusals before claiming, concurrent
SKIP LOCKED claims, expired/stale/forged receipts, exactly one concurrent ack write,
generation exhaustion without wrap, and late lower-ID commits after a higher-ID
acknowledgement. Include an expired retry competing with waiting intents and
a lost sink response during backfill. Check the SQL's bounded-body result
directly, byte-exact limit and oversized UTF-8 refusals with no receipt change.
Pause pool cleanup after refusal and verify that an immediate retry sees the
unlocked record. Test expired, superseded and committed audit receipts
under a delivery lock. Parse representative JSON and compare its closed
field set to the current catalog before adding a synthetic future private
column. Verify wide decimal values, microseconds and identical replay
across session timezone/DateStyle changes. Nonfinite/BC/five-digit years refuse
without claiming. Inject both known-abort SQLSTATEs independently into claim/ack
and prove rollback, single committed generation and nonretryable refusal. JSON
parsing is test-only; production core/PostgreSQL dependencies stay unchanged.

## Runtime

Use the `wdrr-scheduler-runtime` crate for runner and feature checks.

### Worker, dispatch, and recovery

Verify pool rejection before any lane polls with and without wake hints.
Include mismatched worker timeouts and fractional or oversized coordinator leases.
Use paused Tokio time to preserve each polling deadline across repeated false
notifications. Run `outbox_runner` with a retry delay equal to the lease and
with a restarted publisher. Check the idle discovery plans using
[`recovery_plans.sql`](../../crates/wdrr-scheduler-postgres/benchmarks/recovery_plans.sql).

- Use `outbox_runner` for continuous retry after publication failure, same-ID
  delivery, durable acknowledgement, and bounded shutdown of a stalled
  publisher. Check `cargo check -p wdrr-scheduler-runtime --lib` independently
  so its Tokio features do not depend on dev-dependency feature unification.
- Use `claim_worker` for durable start-before-handler order, success/failure
  outbox, retry and exhausted budget, handler timeout and same-token replay
  without another handler invocation, blocked prestart decline,
  prompt started cancellation acknowledgement, confirmed-success precedence, and
  cancellation-preserving decline. With one slot, displace a valid handoff
  and verify prompt decline both before and after the earlier head leaves.
  Gate SQLx cleanup after blocked start, check full refund truncation and
  unchanged rates, and immediately claim for a waiting user. Rerun the
  PostgreSQL attempt-start test when changing decline, and check the
  standalone runtime library build after runtime changes.
- Run `dispatch_postgres` to verify bounded ring continuation, exclusive
  coordinator ownership, and a prestart claim without a start-rate charge.
- Run `partition_runner` to verify resumed bounded visits, two sequential worker
  executions, exact reservations, durable outbox results, and decline of a claim
  returned after shutdown without starting a provider call.
- Run `recovery_runner` to verify the continuous loop recovers an expired
  handoff, expires an unleased job, and terminalizes an insufficient retry
  window, with exact counters and outbox.

For 0081 timing naming/ownership changes, run core timing/handoff/public API tests,
PostgreSQL claim and attempt-start tests, runtime claim_worker/partition_runner,
and management recovery_drills. Distinguish an application-caught timeout
returning Retryable/TerminalFailure from outer handler-budget exhaustion leaving
an uncertain started lease. Preserve persisted budget arithmetic and verify all
workspace targets compile with the renamed accessor/error variant. HTTP contracts
and live workflows are unchanged by the timing rename.

Decision 0085 adds runtime `durable_dispatch_postgres`: two unit checks
and ten ignored PostgreSQL integration scenarios. Use the existing
fixture with per-test database isolation. Run the full binary with ignored tests
included for weighted/mixed-cost order across scan budgets, exact FIFO/credit/
funded-state/counters, held/retry/leased blockers, capacity refusal without debit,
coordinator contention/takeover, provider spacing and shared tenant-user starts
across providers. A contention race may defer its current owner; assert safety
before bounded progress rather than assuming an immediate claim. Capture commands
and timing boundaries are in [the runtime baseline](../../crates/wdrr-scheduler-runtime/benchmarks/README.md).
Do not call claim authorizations network starts or infer production fairness/SLOs
from finite small rings. Rerun existing WDRR reference, ring, claim, attempt-start,
dispatch, ClaimWorker and partition-runner tests when changing this integrated path.
Seeded cases print reproducible inputs and compare unequal FIFOs with the oracle.
Channel-gated real ClaimWorker futures verify bounded overlapping handlers and
out-of-order completion; their changing eligibility does not imply the sequential
oracle prefix or production throughput.

The larger draining-ring scenario compares 8 and 32 users across scan budgets
one and four, retaining work after most users drain. Exact oracle and cross-budget
trace assertions cover FIFO, credit and counters. Keep search bounds proportional
to bounded queue cardinality; observations remain synthetic rather than sustained
load or production fairness evidence.

The empty-queue reactivation scenario admits three successive waves for the same
users and compares each wave with a fresh oracle. Refill must use new job IDs and
continue durable FIFO sequences without rewriting scheduling state or resetting
weights. Verify drained credit, stored weights, counters, cumulative outbox totals
and identical traces across scan budgets; this is sequential refill coverage.

The concurrent-admission scenario holds real started ClaimWorker handlers while
three admission futures and a released worker completion run together. Verify
leased-head successors, new-user arrival, drained-user refill, continued FIFO
sequences, other-user progress, exact queue/partition/global counters, bounded
reservations and one attempt/outbox intent per job across scan budgets one and
four. Leased-only bounded scans may return Continue without capacity refusal.
Do not assume a transaction acquisition order or compare changing eligibility
with the sequential oracle. Controlled overlap does not establish sustained load.

The same-queue completion scenario repeats admission-before-completion,
completion-before-admission, and concurrent polling for the last job in one FIFO
while another user remains leased. Check the intermediate empty state in the
completion-first control, exact successor head/allocator sequences and weight,
continued worker progress, counters and one attempt/outbox per job under budgets
one and four. Ordered controls cover both boundary states; concurrent polling
does not establish both lock acquisition orders.

Decision 0086 adds five ignored runtime `concurrent_resilience_postgres` drills.
Refuse existing databases; use disposable fixtures for started-worker abort with
natural lease expiry, scoped coordinator expiry/takeover, and termination of only
the dedicated named waiting writer backend. Verify actual overlapping handler
entry, current-token completion after takeover, stale scheduling/job authority,
once-only retry recovery/audit, same-input admission reconnect/repeat, exact FIFO
sequences, counters and terminal outbox totals. Control queries use a separate
pool to avoid waiting behind injected foreground locks. Test dispatch barriers
make token-check order deterministic; they are not production recovery authority.
Run the existing durable dispatch binary for shared-path regressions; see the
[fixture commands and limits](../../crates/wdrr-scheduler-runtime/benchmarks/concurrent_resilience.md).
Connection termination before commit does not prove database failover or
ambiguous-commit recovery; worker future cancellation does not cancel providers.

The fourth 0086 resilience drill targets successful completion through a separate
named pool after a real handler returns. Terminate the waiting backend while a
control lock prevents terminal commit, require worker Success(Unavailable), and
check retained lease/token/head/attempt plus zero outbox intents. Reconnect and
complete with the original attempt/event, close the pool, then race two fresh
connection replays and require the same delivery/version with no handler replay
or additional reservation release. Run all four drills and the merged durable
dispatch suite for helper/integration regressions. Known pre-commit interruption
and fresh post-commit replay do not prove an actual lost commit acknowledgement.

The fifth 0086 drill injects an unavailable response only after the real
PostgreSQL success completion commits. Its test adapter reports the committed
receipt out of band to the controller while ClaimWorker receives only
Success(Unavailable). Require durable success/cleared lease, exact counters, two
fresh-connection AlreadyCompleted results with the original delivery/version,
no handler replay and no recovery work/audit. Run all five drills and the durable
dispatch suite after shared helper changes. This is repository-port response
suppression, not a PostgreSQL wire/proxy failure or deployment failover test.

Decision 0087 adds `PartitionPool` supervisor unit tests and a PostgreSQL pool
scenario in runtime `partition_runner`. Run both `cargo test -p
wdrr-scheduler-runtime --lib` and the complete `partition_runner` binary with
ignored tests included. The barrier requires two real started handlers to overlap in each of three waves
with four worker lanes, two permits and two three-job FIFOs. At handler entry,
verify terminal predecessors, the current FIFO head and reservation bounds;
shutdown must drain all six completions, clear heads/credit and release exact
partition/global reservations. This is a regression for local dispatch contention
that previously prevented any handler from starting with four lanes. Check duplicate
worker refusal and retain the sequential/shutdown-after-claim regression cases.
In `wake_hints`, queue a second lane behind the partition mutex. With and
without hints, require no second token or coordinator call on sibling failure,
shutdown during the wait or shutdown in the poll that releases the mutex.
The PostgreSQL unavailable completion case uses a fixture-only rejecting outbox trigger and
a semaphore-blocked sibling. Under 0118, retain the failed job's started
lease, commit the sibling once and let its successor run. With an oversized
event, require the pool to drain and return the permanent error, leaving
four successors untouched. Test an unavailable start with and without hints,
shutdown during backoff, and shutdown during the poll returning a committed
claim. Verify a fresh token after the retry delay and no unauthorized calls.
Remove the trigger in the unavailable completion case and
complete/replay the original attempt with identical receipt and no handler replay.
Check exact partition/global capacity and outbox totals. Synthetic supervisor
tests independently exercise stop/error draining; neither fixture proves provider
cancellation or deployment failover.

The 0087 cross-partition pool scenario holds a real partition writer row lock.
Require another partition to commit while `pg_stat_activity` confirms the first
coordinator query is waiting on a lock. Its observation timeout is shorter than
the blocked dispatch timeout, so serializing unrelated partitions cannot pass by
merely timing out and retrying. Stop before releasing the writer, then verify no
attempt/lease for the delayed job and exact partition/global/outbox counts.

Decision 0089 adds core `retry_backoff` public tests and runtime
`backoff_decisions` delegation/source tests. Run the full core suite and runtime
`claim_worker` binary with ignored PostgreSQL tests included. Its live-backoff
cases exercise both fraction endpoints against database-time readiness bounds,
FIFO/head and exact pending/reservation counts, plus exhausted-budget terminal
failure without sampling and deadline refusal retaining the started lease.
Retain cancellation, timeout, retry and success regressions. Run runtime doctests
for the wiring example and all-feature Clippy/compilation; no HTTP or migration
artifacts change. Core must remain free of RNG/clock/database dependencies.

The configured runtime `recovery_runner` scenario (0096) injects one abort in each
of handoff, unleased expiry and insufficient-window categories. Require one final
audit per category and exact outbox/counter state. Later-category exhaustion must
retain prior category commits and the started lease; a later clean pass finishes
only that job. Keep legacy continuous-run and settings tests. Use independent
fixture sequences for attempts; they are not durable transition counts.

The configured 0097 runtime cases use real PostgreSQL adapters: `outbox_runner`
retries claim or ack then honors publisher-requested shutdown after one accepted
publish and committed acknowledgement. `retention_runner` returns one committed
pass/report through an audit abort and stops without scrubbing the disabled class.
Retain legacy failed-publisher/stalled-publish, cursor/timeout/shutdown tests and
shared admission/classifier regressions. Run default compilation/settings and
feature-enabled functional cases, workspace all-feature checks and doctests.

The 0103 runtime wake tests use Tokio test-time controls only as a dev feature.
Exercise relative database timing, floor after read, original poll cap, timeout,
malformed/incomplete/error fallback, false watch updates and shutdown/closed
channels. Public-port runner tests must distinguish prompt continuations from an
already configured yield and retain error/capacity retry behavior. A stalled
hint cannot hold the pool dispatch lock; validate all lanes before starting.
Run `partition_runner` real PostgreSQL cases through legacy and hint entry points,
including a future retry FIFO, worker waves, cross-partition progress, continued
polling after an unavailable completion and sibling drain after a permanent
completion error. Check that the availability warning carries only its fixed
message using a scoped subscriber. Dedicated load execution stays deferred.

### Tracing and telemetry

Decision 0088 adds the default-disabled runtime `tracing` feature. Run ordinary
runtime all-target tests/checks, feature-enabled all-target Clippy and the
`tracing` capture test. Include PostgreSQL worker, pool, outbox, recovery and
retention binaries with the feature enabled to cover instrumentation on success,
error, timeout and shutdown paths. The capture test uses a per-future subscriber,
stopped runners, closed lazy storage and synthetic private-looking inputs; it
checks only fixed operation names and lane count, balanced span enter/exit, and
no subscriber left installed. Core's normal dependency tree must remain free of
tracing. Collector overhead and deployment exporter delivery require separate
application validation.

Feature capture complements the default-mode and PostgreSQL checks. Inspect
hosted workflow results separately from local runs.

Runtime telemetry (0106) checks must use a scoped subscriber and real SDK exporter
without installing globals. Verify explicit finite/ordered/capped bucket bounds,
exact operation cardinality and targets, privacy from fields/events, unrelated/
long-running span exclusion, subscriber isolation and safe duplicate installation.
Actual dispatch, worker/handler timeout, outbox failure, recovery and retention
paths must close expected spans without authorizing extra work. Preserve default
and tracing-only behavior. Run ordinary runtime suites in default/telemetry modes,
SDK/tracing capture tests, and selected real worker success, handler-budget recovery
and stalled-publication shutdown cases with telemetry enabled. The selected suite
is not the full ignored/load suite. Deterministic load-profile input/order unit
checks are functional; dedicated workload trials remain deferred under 0094.
The exporter/dashboard reference is now validated by the workflow below.

Run `python3 scripts/check-telemetry.py` for static reference checks, `--stdout`
for actual local SDK exports, and `--docker` for the finite real pipeline. Docker
mode validates unavailable-exporter teardown, Collector config, Prometheus config/
exposition and exact count/buckets/resources, three exported traces, both Grafana
provisioned dashboards, every PromQL expression and the live datasource proxy.
It strips ambient OTEL fixture settings and uses unique ephemeral loopback projects
with scoped cleanup. Preserve Prometheus `exported_job`/`exported_instance` resource
mapping checks. Numeric bucket comparison accommodates canonical float spelling.
Management panels correctly return no data until an application-authenticated
scrape is supplied; do not fabricate populated state. Grafana first-start readiness
is a bounded functional guard, not a deployment SLO. No load workload is executed.

### Audit reporting runner and reference

In `audit_reporting_schema_postgres`, verify that the preflight and direct
SQL reject incompatible enqueue types, precision, defaults and nullability.
Check refusal before SQLx records the migration and after replay. Preserve
receipts and verify actual claims for repaired and newly captured rows.

Pure runtime reporting tests check explicit settings, exact operation order,
no later calls after source/sink failure, receipt replay/loss, and every stage's
operation timeout. Use paused Tokio time to verify busy/idle/retry delays and
false stop updates without early polling. Requested/closed shutdown starts no new
work and a blocked sink drains until timeout without acknowledgement. The tracing
capture must include fixed reporting run/step spans with no new fields or leaked
subscriber. These checks are orchestration evidence, not durable sink delivery;
separate actual source/reporting-store integration must prove replay/conflicts.
Before calling a sink, reject a mismatched record/receipt ID or a source record
above the requested byte cap, even when an application repository violates its
port contract. Those refusals must perform neither sink storage nor acknowledgement.

The runtime `audit_reporting_postgres` binary owns two independent databases per
fixture. Its nextest override reserves two global test slots, so four slots admit
at most two dual-store fixtures; retain this weight when adding fixtures. Cargo
test has no such weighting: use two test threads for that binary. Explicit test
URLs must point to separate disposable databases and the role fixture needs
CREATEROLE. Actual pre-upgrade history must backfill through the normal migration.
Verify source writer locks are available during sink calls, source scheduling/audit
data remain unchanged, sink bytes/metadata survive and duplicate xmin is unchanged.
Exercise post-commit response refusal, source ack failure, timeout/shutdown/task
abort after acceptance, replay and immutable conflict refusal. Post-commit wrappers
model uncertain responses; do not call them physical wire/failover evidence.

`python3 scripts/check-audit-reporting.py --docker` is the exact independent CI
command for the application reference. It must build and invoke the real executable,
check specific invalid-setting refusals and sanitized output, initialize two
disposable stores through normal commands, repeat migration/binding without resets,
and verify actual step/continuous delivery, SIGTERM drain and immutable conflict
refusal. Strip ambient application configuration, use loopback ephemeral ports
and unique container names, and clean only owned resources even on failure. The
separate audit-reporting-reference job supplements, rather than replaces, default
Rust dual-store tests. These finite workflow budgets are not deployment/load SLOs.

## Partition management HTTP boundary

Use the `wdrr-scheduler-management` crate for the HTTP suites below. References
to the PostgreSQL crate identify cross-layer regression coverage.

Run `cargo nextest run -p wdrr-scheduler-management --all-targets` for required
operation/target authorization, credential parsing, sanitized errors, wide integer
precision, pre-epoch timestamps, and bounded pagination. Run
`management_postgres`
for setter coverage, authenticated audit identity, no-op audits, policy conflicts,
missing resources, rejected/oversized bodies, and unchanged denied mutations.
Check positional arrays and duplicate fields through the shared extractor.
Verify unsupported queries on every user-rate scope and global repair return
400 after authorization and before body parsing or repository calls.
Use `outbox_http` for nonzero fractional digits beyond nanosecond precision and
`provider_rate_postgres` and `user_rate_postgres` for unexportable intervals.
Check both slot calculations against the actual start anchor with
`attempt_start_postgres` and handler refusal with `claim_worker`.

After contract changes, run
`cargo run -p wdrr-scheduler-management --example export_openapi -- --write`
and verify freshness with its `--check` mode. The Rust `openapi_contract`
tests inspect the generated contract and compare router profiles against
their actual routes. Run the ignored `management_postgres` integration suite
for live alias workflows, including colliding names, cursor continuation,
empty queue readback, authorized changes, authenticated audit, denied and
invalid requests, no-op repeats, and clear.
The management crate's production graph must remain independent of PostgreSQL
and runtime; verify with `cargo tree -p wdrr-scheduler-management --edges normal`.

Run `cargo nextest run -p wdrr-scheduler-management --test jobs_http` for exact
partition/user/job/operation authorization before storage, optional route wiring,
encoded IDs, all lifecycle views, wide integers, pre-epoch timestamps, sanitized
errors, identity mismatch, and canonical bounded delivery cursors. Run
`jobs_postgres`
for real scoped reads, wrong-scope/missing 404, known empty 200, publication states,
exact final pages, unchanged counters/audit, and unavailable database responses.

Run `cargo test -p wdrr-scheduler-management --lib retry_wake::tests` for exact
job-operation authorization before body/storage, closed and bounded JSON,
canonical positive observed versions, authenticated actor forwarding, no-op
views, and sanitized refusal/version/error responses. Run
the ignored `retry_wake_postgres` suite
for inspect/wake/repeat/stale flows, concurrent audit idempotency, preserved
job/queue/capacity/rate/held/paused state, denied/wrong-scope isolation, optional
route wiring, audit rollback, and unavailable storage.

Run `cargo test -p wdrr-scheduler-management --test openapi_contract` for
router profile parity, authorization before storage, OpenAPI authentication,
cache and challenge metadata, wire bounds, and snapshot parity. Edit Rust DTOs,
metadata, and registrations as contract sources.

Run the ignored `lifecycle_postgres` suite
for opt-in cancellation/expiry authorization, closed/bounded bodies, exact scope,
repeats, deadline and lease rules, event/audit rollback, lock-wait scope changes,
version exhaustion, and unavailable storage. The PostgreSQL
`scoped_lifecycle_postgres` tests exercise all scope predicates without waiting
on an owner's capacity lock and races with legacy cancellation/expiry writers.

Run `cargo test -p wdrr-scheduler-management --test outbox_http` for global
operation authorization before query parsing/storage, paired precision-preserving
cursors, query bounds, page/health wire semantics, and sanitized adapter failures.
Run the ignored `outbox_postgres` suite
for cross-partition/tied-time continuation, complete/incomplete health classes,
router composition, unavailable storage, unchanged durable state, and read-only
connections. Live checks use separate synthetic global/page/health credentials
and preserve all existing partition/job workflows. No credentials are committed.

Run `cargo test -p wdrr-scheduler-management --test reconciliation_http` for
independent exact-scope permissions, authorization before query/body parsing,
closed/bounded inputs, incomplete/null match flags, decimal strings, typed
repair outcomes, and read-only constructor isolation. Run
the ignored `reconciliation_postgres` suite
for detect/repair/recheck/repeat, audit rollback, limit/quota refusal, credit/head
rules, read-only checks including expired leases, missing scope, and authoritative
recounts after a writer-lock wait. The live fixture uses a held FIFO with deliberate
head/count drift and tests both scoped repair workflows after existing job/outbox
flows. Neither repair changes global capacity or emits outbox events.

Global capacity HTTP (0078) adds `capacity_http` and `capacity_postgres` management
tests. Run the latter with ignored tests enabled against isolated PostgreSQL
fixtures for cross-partition detect/refuse/repair/recheck/repeat, authenticated
global audit, concurrent no-ops, audit rollback, policy refusal, read-only
connections, and recount after waiting on the singleton writer lock.

Eligibility diagnostics (0079) add management `eligibility_http` and ignored
`eligibility_postgres` tests, plus core public-port/limit checks. Verify partial,
complete, empty and missing partitions; simultaneous blockers; all shared-rate
scopes; due retries, leases, held/paused/draining gates; sampled readiness age;
corrupt sampled/lookahead metadata; authorization before parsing; read-only
connections and unchanged durable state. The management PostgreSQL test captures
sparse/dense plans with long terminal history; record candidate bounds, indexed
head and outstanding lease probes, and buffers without treating fixture timing
as production evidence.

Metrics/recovery drills (0080) add management metrics_http and ignored
recovery_drills tests. Verify bounded configuration/label safety, text metadata
and unique series, independent global authorization before reads, closed queries,
all-or-error sanitized failures, complete/partial samples, omitted ages, and local
counter concurrency/saturation. Reproduce coordinator takeover, expired handoff,
handler-budget exhaustion, partial recovery failure, cycle timeout/shutdown, and publisher
outage using disposable PostgreSQL; assert fencing, once-only releases, FIFO,
external uncertainty, stable delivery IDs, and read-only unchanged state. These
are local deterministic drills, not deployment chaos/restore validation.
The Rust HTTP and PostgreSQL tests check text success, JSON errors, fixed labels,
and sample semantics.

## Cache

The 0104 cache codec checks must round-trip all seven families, all shared scopes,
wide values above JavaScript's exact integer range, nullable and pre-epoch/
sub-microsecond observations, modes/status/blockers and bounded queue pages.
Check exact and over-limit encoding, over-limit rejection before parsing, closed
and duplicate fields, positional arrays in place of objects (including nested
records), wrong deployment/key/family, unsupported schema, canonical
decimal fields and malformed projections. Preserve source page data and exclude
payload/credential/mutation-token fields. Keep serialization in the optional
member and inspect the core normal dependency tree. These checks do not prove
cache expiry, Redis availability, fallback or rebuild; test those separately.

The 0104/0105 L1 checks additionally exercise exact expiry/remaining residency,
LRU capacity, explicit loss, known-version floors, absence/errors/invalid sources,
oversized uncached success, bounded partial refresh and source timeout/cancellation.
Check that a recently used expired entry is evicted before a live entry,
including after repeated reads of the same key.
Use deterministic injected elapsed clocks, paused Tokio time and notified in-flight
reads for clear/regression generations. Test TTL addition overflow independently
of wall time. Run cache doctests, default/all-feature workspace checks and Clippy;
core's normal dependency tree must remain empty. L1 evidence does not substitute
for real Redis expiry/outage/rebuild, PostgreSQL composition or deferred load work.

Redis-feature checks run separately from default cache builds. With Docker, run
`cargo nextest run -p wdrr-scheduler-cache --all-targets --features redis --run-ignored all --test-threads 2`.
Eight ignored real Redis fixtures cover exact identity/byte bounds, persistent/
expired/overlong/wrong-type data, corruption, minimum versions, L1 promotion TTL,
local/Redis exact-key loss, bounded rebuild and outage source fallback. A local
silent TCP endpoint checks bounded handshake and absence of automatic retries.
It needs local socket permission. Use a fixed-endpoint bounded CLIENT PAUSE for
reconnect checks and independent read/write timeout checks on one connection.
Docker stop/start may remap ephemeral ports. Three additional PostgreSQL/Redis
fixtures verify source composition, exact loss/rebuild, durable-state preservation,
version floors and gated authoritative progress under stale advice/loss.
User-deferred load validation remains separate.

The cache feature CI command includes three compound PostgreSQL/Redis fixtures;
two test threads permit at most four simultaneous containers. All seven source
families must round-trip/rebuild without durable writes. Real stale ready advice
must fail current hold/FIFO/fence/start gates, and source failures must stay errors.
Continuous sequential/pool runs must keep polling and shut down under far-future
L1/Redis advice and Redis loss without leasing future work. Their broad timeout
is a functional deadlock guard, not a latency SLO. Wrapper consumer tests retain
exact limits/timestamps, provenance, incomplete/absent/error semantics and timeout
mapping. Keep default library dependency audits separate from dev integrations.

## Deferred load and production acceptance

[Decision 0094](../../docs/decisions/delivery.md#decision-0094) defers dedicated
load execution and production acceptance. Keep functional correctness/race/failure/regression checks
active. Exclude `retention_load_postgres` and `dispatch_load_postgres` when selecting
the current phase's ignored PostgreSQL suite, and record those exact exclusions;
do not describe that run as the complete ignored/load suite. Preserve load code,
historical captures and future acceptance criteria. The hosted workflow retains
its existing ignored-suite coverage.

Both load binaries require fresh containers per profile. Check each of the
five ignored entry points with `WDRR_TEST_DATABASE_URL` and then
`WDRR_TEST_DISPOSABLE_CLUSTER_URL` set separately to a dummy value. Expect
an explicit refusal naming the variable before URL parsing or fixture setup.

### Retention workloads

The ignored PostgreSQL `retention_load_postgres` comparison runs fresh containers
for maintenance-off/on profiles with concurrent producers, cancellation,
admission retries and publication. Follow the bounded profile inputs and measurement
limits in [the load notes](../../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md).
The full hosted ignored suite includes the small profile. Larger profiles use
explicit load commands. Validate invariant/audit/content accounting and
protected state, and retain raw synthetic observations. Do not infer production
SLOs, exact per-query wait attribution, vacuum capacity or physical erasure from them.

Extended retention load validation defaults to two trials with alternating mode
order, configurable deterministic entropy and optional pacing/settling. Test-only
SQLx tracing records actual acquisition latency; a separate bounded PostgreSQL
observer samples waits without query/payload capture. Run the instrumentation
calibration and dropped-pass restart tests in the same test binary. Preserve
lower-bound/missed-sample/truncation semantics and identify acquisition setup time
separately from claims about pure pool queueing. The longer command observes
lagging dead-tuple/autovacuum statistics without forcing VACUUM or changing policy.
Captures document these limits and do not close deployment/production acceptance.

### Dispatch workloads

The ignored runtime `dispatch_load_postgres` workload compares sparse and
dense active subsets in fresh containers. Run its unit input
check, held-lock/pool-occupancy calibration, and default bounded workload. See
[profile commands and measurement limits](../../crates/wdrr-scheduler-runtime/benchmarks/dispatch_load.md)
for larger explicit runs. Require actual producer/handler overlap, FIFO ordinal
entry, bounded handlers/reservations, exact sampled committed counters/heads,
final job identity/sequence/payload and one success/outbox intent per job. Sampled
pool occupancy is not acquisition latency; lock rows/ages are neither complete
wait counts nor exact total waits. Drop outstanding JoinSets on failure/timeout.
Finite arrivals and draining do not establish a steady state or production SLO.

Repeated dispatch load trials default to two, accept 1–4 and alternate
sparse/dense order with a fresh database per profile/trial. Verify trial bounds
and schedule without environment mutation, then run the complete default suite
and the documented constrained pool/worker/handler configuration. Every workload
observation/distribution must identify trial, position and profile. Preserve
individual quantiles and invariant checks rather than averaging percentiles;
combined configuration changes cannot isolate individual parameter effects.
Legacy captures retain their original single-trial inputs and meaning.

Registered dispatch-load populations accept 32–2,048 queues (default 128),
independently of the active subsets and job inputs. Verify bounds and that the
maximum active population fits, then capture repeated 128/1,024 configurations.
Check complete inactive-row snapshots before/after, exact seed/job/outbox counts,
continued workload sequence two and all existing invariants. Profile labels must
include registered cardinality; setup timing is separate. Larger observer scans
and retained seed history confound index/latency attribution, so do not present
these captures as proofs of asymptotic traversal bounds or production SLOs.
