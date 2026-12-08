# 0110 — Library completion audit and verification contract

Status: Implemented and verified library completion; load/application gates remain external.

## Scope

Apply [0109](0109-library-delivery-scope.md) to the existing roadmap without
removing required scheduling semantics. Keep deployment/application acceptance
outside library delivery and load/performance execution deferred under
[0094](0094-main-implementation-before-load-validation.md).

This audit records implemented behavior, the closed coverage gaps and final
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

These coverage boundaries were matched against the applicable fixtures in the
final default/all-feature runs below. Their finite fault/model limits remain.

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
retry behavior changed. Fresh full-suite results are recorded below.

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
the final matrix below was repeated after committing this fixture repair.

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

The source/test audit and completed matrix below close the in-scope library
checklist. Deferred load and application acceptance remain explicitly open.


## Verified final matrix

All 22 verification stages returned zero on clean implementation/test commit
`66d8d79afce259f4b808f05285c81404e373d793`.
The final documentation commit changes only Markdown; runtime,
schema, tests, feature configuration, generated contracts and validation scripts
remain identical to this verified commit. Local toolchain: Rust 1.97.1, Cargo
1.97.0 and Postman CLI 1.75.0; PostgreSQL fixtures use disposable PostgreSQL 17.
Hosted CI was not triggered, and no push, merge or publication was performed.

| Gate | Verified result |
| --- | --- |
| Default workspace functional suite | 602 passed, zero failures; two load binaries filtered out. |
| All-feature workspace functional suite | 623 passed, zero failures; includes real PostgreSQL/Redis composition and telemetry; two load binaries filtered out. |
| Tracing-only runtime functional suite | 90 passed, zero failures; runtime dispatch load binary filtered out. |
| Independent feature boundaries | Runtime library default/tracing/telemetry and cache library default/Redis all compile independently of dev-feature unification. |
| Core dependency boundary | `cargo tree -p wdrr-scheduler-core --edges normal` contains only core itself: zero normal dependencies. |
| Clippy | Workspace all-target checks pass with `-D warnings` in default and all-feature modes. |
| Doctests | Workspace default: 6 passed; all-feature: 8 passed; tracing-only runtime: 2 passed. |
| Format and patch hygiene | Workspace rustfmt check and `git diff --check` pass. |
| OpenAPI/collection drift | Generated spec and local v3 collection checks pass; 31 operations and fifteen router profiles remain unchanged. |
| Collection structure | 164 requests lint with zero errors and warnings. |
| Live management HTTP | Real PostgreSQL/loopback fixture: 164 requests and 718 assertions pass; exact shared-rate audits verified, with no extra audits from repeats/denials. No cloud results published. |
| Telemetry reference | Actual stdout SDK and finite OTLP/Collector/Prometheus/Grafana pipeline pass: exact count/buckets/resources, three traces, two dashboards and nineteen queries; unavailable-exporter teardown checked. |
| Reporting reference | Actual independent source/reporting PostgreSQL stores pass CLI guard/setup/binding/delivery, immutable replay/conflict and SIGTERM checks. |
| Documentation | All 83 inventory requirement IDs retained; local link targets checked across 127 active Markdown documents; application/deferred/optional work stays explicit. |

The selected functional suites report no skipped tests. Filtered load binaries
are excluded before execution and are not included in those selected counts.
The matrix preserves reporting fixture weights and bounds Docker concurrency:
workspace default/tracing use four test threads; the all-feature workspace uses
two, including compound PostgreSQL/Redis fixtures. These are functional bounds,
not workload, latency, recovery or durability SLO evidence.

Reproduce the functional suites:

```sh
cargo nextest run --workspace --all-targets --run-ignored all --test-threads 4 --no-fail-fast -E 'not binary(dispatch_load_postgres) and not binary(retention_load_postgres)'
cargo nextest run --workspace --all-targets --all-features --run-ignored all --test-threads 2 --no-fail-fast -E 'not binary(dispatch_load_postgres) and not binary(retention_load_postgres)'
cargo nextest run -p wdrr-scheduler-runtime --all-targets --features tracing --run-ignored all --test-threads 4 --no-fail-fast -E 'not binary(dispatch_load_postgres)'
```

Reproduce the artifact and integration checks:

```sh
cargo run -p wdrr-scheduler-management --example export_openapi -- --check
python3 scripts/generate-management-collection.py --check
postman collection lint postman/collections/partition-management
python3 scripts/check-management-contract.py
python3 scripts/check-telemetry.py --stdout
python3 scripts/check-telemetry.py --docker
python3 scripts/check-audit-reporting.py --docker
```

Reproduce compiler/documentation boundaries:

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --doc
cargo test --workspace --doc --all-features
cargo test -p wdrr-scheduler-runtime --doc --features tracing
cargo check -p wdrr-scheduler-runtime --lib
cargo check -p wdrr-scheduler-runtime --lib --features tracing
cargo check -p wdrr-scheduler-runtime --lib --features telemetry
cargo check -p wdrr-scheduler-cache --lib
cargo check -p wdrr-scheduler-cache --lib --features redis
cargo tree -p wdrr-scheduler-core --edges normal
cargo fmt --all -- --check
git diff --check
```

Representative load/performance/storage validation remains deferred under 0094.
Applications still own operational profiles, provider clients/timeouts/idempotency,
credentials, pools, hosting, deployment/failover/restore/canary/rollback acceptance
and production approval under 0109. No application result, external exactly-once
execution, production SLO or exhaustive-interleaving proof is inferred from these
finite library checks. Optional quarantine/successor release and partitioned
scheduling remain future capabilities rather than unfinished baseline work.
