# 0110 — Library completion audit and verification contract

Status: Accepted audit scope; verification in progress.

## Scope

Apply [0109](0109-library-delivery-scope.md) to the existing roadmap without
removing required scheduling semantics. Keep deployment/application acceptance
outside library delivery and load/performance execution deferred under
[0094](0094-main-implementation-before-load-validation.md).

This audit distinguishes implemented behavior, a required coverage gap and final
verification. Historical phrases such as “remaining job/policy controls” are not
an unlimited feature list and do not establish absent implementation.

## Required control surface

The authoritative generated OpenAPI currently contains 31 operations: fifteen
reads and sixteen mutations. Inspect `management/src/openapi.rs`, the registered
router constructors and PostgreSQL implementations together, rather than treating
the spec alone as implementation evidence.

| Requirement | Existing implementation and evidence |
| --- | --- |
| Pause/resume and admission drain/resume | `partition_pause.rs`, management `controls.rs`, pause/drain PostgreSQL and HTTP tests (0060/0067/0071) |
| Queue hold/release and weight | `queue_hold.rs`, `queue_weight.rs`, management controls and tests (0054/0060/0071) |
| Provider interval, concurrency and unstarted cap | `provider_rate.rs`, `provider_concurrency.rs`, `unstarted_capacity.rs`, controls/tests (0065/0067/0068) |
| Shared user interval at provider/tenant/namespace scope | `user_rate.rs`, independently authorized inspection/mutation routers and tests (0102) |
| Scoped job cancellation, expiry and future-retry wake | Scoped PostgreSQL ports, management `lifecycle.rs`/`retry_wake.rs` and tests (0070/0073/0074) |
| Queue/partition/global consistency checks and audited repair | PostgreSQL reconciliation/repair adapters, separate scoped/global permissions and tests (0076/0077) |
| Partition/queue/job/delivery/eligibility diagnostics | Bounded inspection ports, SQL predicates, registered views and tests (0061/0064/0069/0072/0078) |
| Global outbox observation and metrics | Independent authorizers, bounded observations, no publication authority (0075/0079) |

No named baseline control above is missing. New terminal replay, bulk state edits,
quota/timing mutation or publication-flag commands must not be invented to satisfy
an unspecified TODO. They require their own accepted semantics and scope; this
audit neither implements nor claims them. Quarantine remains optional under 0083.

## Correctness and failure coverage

Existing finite suites cover the independent WDRR oracle/generated inputs,
overlapping workers, FIFO/capacity/rates, coordinator takeover, old-token refusal,
connection/response loss, known-abort retry, cancellation/expiry races, outbox
replay, retention concurrency and PostgreSQL/Redis fallback. Decisions 0084–0086
and 0090–0107 identify the precise fault/model limits. Broader workload/SLO claims
and unbounded random combinations are not inferred from those fixtures.

The audit identified one explicit roadmap item needing a composed regression:
with provider concurrency
and unstarted capacity both one, a lost unstarted or committed-start worker must
retain capacity until normal recovery, then permit another ready user and FIFO
successors to progress. Verify natural PostgreSQL time expiry, late-token refusal,
attempt/rate semantics, once-only recovery, final counters and outbox. Existing
concurrency-one worker tests prove isolated retention; other composed recovery
drills use higher concurrency. Keep this regression in library tests, not a host.

The two `claim_worker` regressions are now implemented and passed in a targeted
real PostgreSQL run: `single_slot_lost_handoff_recovers_other_user_and_fifo_successors`
and `single_slot_lost_started_worker_recovers_other_user_and_fifo_successors`.
`cargo nextest run -p wdrr-scheduler-runtime --test claim_worker --run-ignored only
--test-threads 2 -E 'test(single_slot_)'` ran two tests successfully (18 unrelated
tests filtered out). The started case waits for the existing 30-second lease;
the 60-second poll timeout guards deadlock rather than asserting a recovery SLO.
Both check unchanged provider/user start slots, preserved head/attempt/pending
state, once-only recovery, stale-token refusal, another user followed by FIFO
successors, three successful handler calls/events and zero final reservations.
This targeted evidence does not replace the final complete suite.

### Requirement-to-fixture audit

These are inspected coverage boundaries, not fresh passing results. The final
default/all-feature runs must exercise the applicable fixtures before acceptance.

| Required property | Concrete evidence to run and inspect |
| --- | --- |
| Bounded credit, weighted/cost progress and scan continuation | Core `wdrr_reference` checks all 144 two-queue weight/cost combinations for 100 claims; runtime `durable_dispatch_postgres` compares an independent arithmetic oracle, default eight seeded generated cases and scan budgets 1–4. Hand-checked prefixes validate the oracle. |
| FIFO and independent progress with overlapping workers/admission | Runtime `durable_dispatch_postgres`, `partition_runner` and `concurrent_resilience_postgres`; compare heads, leases, counters and terminal history, including reordered completion and drained queue reactivation. |
| Coordinator takeover and stale job authority | PostgreSQL `coordinator_postgres`, claim/start/renewal tests and runtime takeover drills; takeover does not invalidate a live current-token completion. |
| Shared rate and capacity ceilings | PostgreSQL attempt-start, provider concurrency/unstarted-cap, shared user-rate and claim-capacity tests; runtime cross-provider start contention and capacity-refusal oracle cases. |
| Lost workers, timeout and shutdown | Runtime `claim_worker`, `recovery_runner`, `partition_runner` and concurrent resilience fixtures; the new single-slot cases compose natural expiry, stale-token refusal and all remaining FIFO work. |
| Atomic terminal effects and competing commands | PostgreSQL completion, cancellation, expiry, retry and terminal-recovery fixtures, including rollback on outbox failure and idempotent concurrent repeats. |
| Bounded conflict retry without duplicate durable effects | 0090–0102 writer/recovery fixtures, including real admission serialization conflict, both injected known-abort codes, exhaustion, drop and fresh-state races. Injected codes are not an engine deadlock-cycle proof. |
| Uncertain publication and completion response | Outbox dispatcher/runner plus concurrent resilience fixtures; committed-response suppression is a port-level fault model, not physical wire acknowledgement loss. |
| Retention safety and resumability | PostgreSQL `retention_postgres` and runtime `retention_runner`: bounded scrub, preserved active/unpublished work and identity, retries after scrub, competing writers and dropped passes. Dedicated retention load trials remain excluded. |
| Cache loss, stale advice, fallback and rebuild | Cache `redis_store`, `redis_layers` and PostgreSQL composition fixtures: real Redis expiry/outage/exact-key loss, source errors, version floors, current fenced claim/start gates and continuous polling. |
| Bounded observations, authentication and exact-scope authorization | Management router/PostgreSQL fixtures and saved live collection, with independent partition/job/global/outbox/capacity/metrics/shared-rate permissions and no read authority to execute. |
| Optional observability and reporting integration | Runtime tracing/telemetry/reporting tests, two-store reporting fixtures and reference validators; finite local counters/exports do not establish production liveness, storage durability or latency SLOs. |

M3.07's former “broader randomized failure/cache/load properties” does not name
an additional functional invariant. Its required shares/FIFO/rates/deficit
properties map to the finite reference/generated checks and composed races above;
cache failure properties have their own real integration fixtures. This audit
does not promise exhaustive interleavings or turn deferred load acceptance into
a library gate.

## Final acceptance evidence

The initial default functional baseline ran 600 tests: 588 passed and 12 failed.
Every failure occurred in legacy fault setup that tried to drop `scheduler_audit`,
which the 0107 reporting ledger now references. The command under test was never
reached. Replacing all twelve drops with the shared fixture's insert-rejecting
trigger preserves schema/capture and the original error/rollback assertions.
The targeted rerun passed all eleven affected PostgreSQL tests across eight
binaries and the management capacity HTTP test. No production schema, adapter or
retry behavior changed. Fresh full-suite results remain required below.

An all-feature compilation overlapped a commit hook's temporary unstaged-change
stash and was explicitly stopped, along with its waiting verification batch.
It is not acceptance evidence; full verification must use the stable committed
fixture repair. The successful targeted single-slot and rollback runs above used
their intended source trees.

The clean `a6afd9b` matrix passed all 602 default and 623 all-feature functional
tests, live HTTP (164 requests/718 assertions), reference validators and static
checks. The additional tracing-only runtime run passed 89/90: its hinted pool
drain fixture asserted a hint read after allowing a fixed 200-millisecond future
readiness window to elapse during setup/scanning. All drain/state/replay assertions
had passed; hint reads are advisory and legitimately unnecessary once work is due.
The fixture now waits for an actual PostgreSQL hint observation with zero handler
calls before releasing readiness. The sequential fixture uses the same handshake
and then retains a real database-time retry delay. Existing drain, FIFO, counter,
replay and hint-read assertions remain. All nine affected integration tests passed
with tracing enabled after this repair. Production runtime code is unchanged;
repeat final verification against the committed fixture repair before completion.

The subsequent `a3a480a` matrix passed all 22 stages, including 602 default,
623 all-feature and 90 tracing-only tests. A final fixture audit then tightened
the handshake precondition: the initial ten-minute readiness hold stays inside
the synthetic one-hour business deadline, and both fixtures require a complete
future timed hint before releasing work. An empty-advice fallback cannot satisfy
that assertion. All nine affected tracing-enabled integration tests passed with
this stronger condition. This changes test setup/assertions only; final matrix
evidence must use the committed version of this coverage strengthening.

- Default and all-feature functional workspace suites, including PostgreSQL,
  explicitly exclude `dispatch_load_postgres` and `retention_load_postgres`.
- Validate Redis-feature PostgreSQL/cache composition with at most four containers;
  retain two-slot reporting fixture weights and cache compound-fixture limits.
- Check default/optional feature boundaries, empty core normal dependencies,
  formatting, Clippy and doctests.
- Check generated OpenAPI/collection drift and run the existing library management
  HTTP fixture/collection; do not recreate the removed application host.
- Inspect required finite failure/maintenance cases, public configuration/docs and
  links, then update the inventory/checklist with actual results and limitations.

No checklist item is closed by this contract alone. Record code/commit identity,
commands, counts, exclusions, failures/fixes and unverified application/load gates.
