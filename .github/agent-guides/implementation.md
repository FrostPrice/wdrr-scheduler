# Implementation guide

## Repository layout

The workspace separates core contracts, PostgreSQL durability, Tokio runtime,
optional management HTTP and optional cache projections. See the
[root overview](../../README.md#workspace) for package responsibilities and the
[implementation inventory](../../docs/implementation-status.md) for source/test evidence.
Read the [active design](../../docs/0002-wdrr-scheduler-design.md) before behavior changes.

The core exposes model, policy and ports through its public root. PostgreSQL owns
migrations and durable adapters; runtime composes those adapters with application
handlers. Management owns Axum/Utoipa DTOs and authorization boundaries. Cache
owns serialization, L1/Redis and advisory projections. No cache grants execution authority.

Keep one contract area per internal module and preserve public root reexports
when extracting modules. Prefer cohesive helpers over generic abstractions that
hide transaction boundaries or lock order. Integration tests live in each
crate's `tests/`; fixtures remain application-independent.

### Module organization

Group related operations in a private domain directory with a `mod.rs` entry
point. Inside `queue/`, use `hold.rs`, `weight.rs` and `repair.rs` rather than
repeating the directory name in each filename. Keep each transaction or port
in its own focused file; a domain module is navigation and ownership, not a
new catch-all implementation. Reexport consumer-facing types through the same
crate root. Intermediate public reexports inside private modules do not make
those module paths public.

| Crate | Internal groups |
| --- | --- |
| Core ports | `queue/`, `partition/`, `dispatch/`, `lifecycle/`, `recovery/`, `outbox/` |
| PostgreSQL | Matching operation groups; `inspection/` retains its shared read decoders and SQL |
| Runtime | `partition/` owns dispatch, runner, pool and wake hints; `worker/` owns execution and retry decisions |
| Management | `jobs/` owns scoped inspection, lifecycle, retry wake and wire conversion; `dto/` and `metrics/` retain their existing groups |
| Cache | Existing compact top-level responsibilities and `codec/` remain sufficient |

Keep cross-domain concerns such as reconciliation, transaction retry, shared
policy-control results and shared user rates outside a misleading single-domain
group. Do not add directories for isolated files just to mirror another crate.
When moving code, inspect embedded SQL paths, feature gates, generated route
registration and tracing metadata. Runtime span targets are explicit where
module moves would otherwise change them; preserve the fixed targets consumed
by telemetry. Test names remain stable even when implementation paths change.

Decision history is collected by topic under `docs/decisions/`. Keep milestone
outcomes in the concise roadmap and detailed source/test evidence in the inventory;
do not append repeated capability progress paragraphs to entry-point documents.

## Public boundaries

Keep each internal module centered on one contract area. Core's `src/lib.rs`
reexports model, policy, and ports; the PostgreSQL crate reexports its durable
adapters. Do not expose private module paths or persistence types merely to
make one implementation convenient. When a public type or port changes,
exercise it from core's `tests/` through `wdrr_scheduler_core` imports, as an
application adapter would. Keep SQLx and migrations in the PostgreSQL member
and follow the [workspace guide](workspace.md) before adding members.

Keep the scheduler core independent of application domain types and any
particular message transport. Model a provider, namespace, tenant, effective
user, job, cost, and deadline as explicit values. Resolve an application's
identity hierarchy at its adapter boundary before admission; persist the
resolved effective user for fairness and rate accounting.

Optional display aliases under decision 0112 belong to provider partitions
and effective-user queues. Set initial values during provisioning or admission
and audit later edits. Preserve canonical IDs in authorization, scheduling,
continuation cursors, and metric labels. Resolve alias queries in inspection.

Expose stable, idempotent operations for admission, claim, attempt start,
completion, retry, cancellation, expiry, and inspection as each
milestone calls for them. Keep provider execution behind a handler interface
and outbox delivery behind a publisher interface. Use versioned payloads or
durable payload references with a declared size limit. Avoid a provider name,
business event, or transport format hard-coded into the generic crate.

Keep the prestart `ClaimedJob` separate from the `StartedAttempt` passed to
`JobHandler`. The attempt-start repository constructs the latter only after its
fenced attempt-start transaction commits both rate slots and the attempt
marker; the pure Rust constructor does not establish that fact.

Use the pure `WdrCredit` transitions only on authoritative queue state loaded
inside fenced preparation and claim transactions. Do not keep its value as an
independent pod-local ring, and do not use the small in-memory reference test
harness as the production scanner. Preparation persists cursor, visit phase,
and funded deficit; claim revalidates readiness and identity under locks and
persists debit, cursor movement, and the lease together.

The first versioned migration in `crates/wdrr-scheduler-postgres/migrations/`
covers admission and reserves claim/lifecycle fields; it does not implement
those paths. Reconcile future migrations with
the active design and [decision 0021](../../docs/decisions/postgres.md#decision-0021).
Follow the [migration guide](migrations.md) for naming, replay, and verification.
Prefer clear transaction boundaries over broad repository methods that hide
lock order. Keep external calls, Redis access, and event publication outside
PostgreSQL transactions.

## Change discipline

- Deliver a reviewable capability package with an explicit acceptance checklist,
  related implementation outcomes, invariants, and failure cases. Keep small
  buildable commits within the branch; do not stop after each adapter. Avoid
  building optional partitioned mode during strict-mode work.
- Add configuration with validation and documented scope. Weight, cost, rate,
  quotas, lease lifetime, and retry policy need bounded values. The planned
  retention policy must also define explicit bounds.
  `ProviderLimits` validates independent positive start intervals and leased
  capacity; it does not enforce them. Keep provider policy per partition and
  choose operational ranges in Milestone 0 before persistence.
  `UserRateLimit` uses the same interval normalization, while `UserRateScope`
  determines the shared key. Neither value type authorizes an attempt.
  `HandoffLimits` validates the cap against provider concurrency and the
  normalized handoff/request/margin budget against the initial lease. It has
  no defaults and does not reserve capacity or enforce a runtime deadline.
- Keep control-plane state inspectable: partition, user queue, job, and
  outbox transitions should have stable IDs and structured outcomes.
- Separate administrative inspection from mutations. Mutations require a
  durable audit trail and must not raw-delete active work.
- Update the active design and this guide when actual implementation choices
  change their described contract. State explicitly what remains unimplemented.
- Keep examples synthetic and public-safe. Do not copy identifiers, service
  topology, rates, payloads, or operational data from another repository.

The opt-in `partition_management_router_with_job_lifecycle` extension in 0075
requires scoped cancellation/expiry ports and application-owned terminal events
and outbox limits. `CancelJob`/`ExpireJob` permissions are distinct. Existing
constructors do not expose these commands; the new documentation profile contains
15 operations. Preserve existing lifecycle behavior and current-job semantics
without adding version preconditions or bypassing lease-safe recovery.

Global outbox HTTP reads use a separate `outbox_inspection_router`,
`OutboxAuthorizer`, and `OutboxOperation` under decision 0076; never fabricate a
partition key or reuse a partition grant for global access. Existing partition
constructors retain their capabilities. Keep authorization before query parsing,
paired lossless timestamp/ID cursors, full-page continuation hints, and explicit
health sample completeness. Compose routers with one retained Axum fallback.

Scoped queue/partition check/repair HTTP uses the separate constructors in 0077.
The read-only constructor requires only reconciliation ports; the explicit repair
constructor adds queue and partition counter repair repositories. Keep each
operation's exact-target permission separate, authorization before parsing,
limit-plus-one observation semantics, and authenticated repair audit identity.
Never accept client corrections or use a prior report to authorize a repair.
Global capacity repair is not part of these constructors.

Global capacity HTTP uses the separate read-only and repair-enabled constructors
in decision 0078. Require independent global `CapacityAuthorizer` permissions
before parsing or repository access; partition/job and outbox access does not
imply capacity access. Preserve bounded lookahead/null incomplete matches.
Repairs accept reason/budget only and recount under the singleton capacity lock,
which also excludes admissions and terminal transitions across partitions.
Audit authenticated actors and actual corrections atomically; no-ops and refused
counts add no audit. Preserve all queue/partition state and policy limits.

Bounded partition eligibility (0079) reuses the point queue diagnostic decoder
and blocker classification. Limit candidates before FIFO-head/shared-rate probes
in one statement; use bounded lateral lookups and the existing active inspection
index. Decode/classify only the requested prefix, not lookahead. The standalone
HTTP constructor requires independent exact-partition InspectEligibility access.
Readiness age is elapsed time since persisted ready_at, not continuous eligible
time. Keep incomplete samples explicit and preserve existing constructor ports.

Operational metrics (0080) stay in management with no production PostgreSQL or
runtime dependency. The core RecoveryObserver receives fixed categories/results;
additive runtime observed methods retain prior literal construction and behavior.
Applications share a local RecoveryMetrics object with the runner/exporter.
MetricsAuthorizer grants configured partition and global outbox visibility
independently of other permissions. Targets/budgets are fixed and bounded at
construction; never derive labels from job/user identities or request input.
Reuse eligibility/outbox validators across JSON and text to preserve sample
semantics. Failed scrapes emit no partial success or cached stale values.

Use ExecutionTiming::handler_timeout for the generic outer handler-future budget
under decision 0081. Provider-client timeouts, classification and idempotency
belong in the application JobHandler. The runtime sees generic outcomes and
retains lease-safe recovery when the handler supplies no result. Keep handoff,
handler budget, margin and lease arithmetic unchanged during the pre-release
naming migration; do not rename already generic persisted start_budget_us.

Decision 0083 keeps individual-job quarantine/sideline and successor release
optional, while restoring retention/cleanup as required planned work. Do not
implement quarantine as a prerequisite for storage maintenance. Before cleanup,
define application-supplied retention windows, bounded batches, eligible data,
audit/history handling, and idempotency/publication/reconciliation safety.
Decision 0084 implements bounded payload scrubbing below; existing queue
hold/release, cancellation, business expiry, audit/outbox, and lease/deletion
safety remain required.


Decision 0084 implements global opt-in content retention through the core
RetentionRepository, PostgresRetentionRepository, and RetentionRunner. Keep
candidate selection bounded before blocker checks; follow independent timestamp/ID
cursors past skipped rows and restart sweeps. Preserve terminal/publication age
anchors and atomic actor/reason/window/size audits. Retain identity/lifecycle,
delivery metadata and audit indefinitely; do not infer permission for physical
deletion or audit pruning. New admission readers must compare scrubbed content
with SHA-256 while retaining exact other immutable comparisons; older readers
safely reject scrubbed retries and must be upgraded before maintenance is enabled.
No management HTTP or generated API artifacts change for this capability.


Runtime's optional default-disabled `tracing` feature instruments async operation
boundaries under decision 0088. Use `skip_all` with fixed names; do not add argument,
return-value or error-body capture. The only current dynamic field is pool lane
count. Never install a subscriber/exporter in a library or hold an entered-span
guard across await. Applications own backend wiring and deployment context.
Keep tracing dependencies outside core and preserve feature-disabled behavior.


Core `RetryBackoff` (0089) computes a capped exponential equal-jitter delay from
explicit positive initial/maximum ceilings, a one-based started attempt and a
caller-supplied fraction. Preserve conservative microsecond rounding, BIGINT
bounds, constant-time saturation and the separation from `RetryPolicy` attempt
budgets. Never infer retry authority or failure classification from the delay.

Runtime `BackoffDecisions` optionally replaces just the wrapped retry-delay
callback; delegate all event methods and their errors unchanged. The application
owns `RetryJitterSource` and must supply nonblocking fresh samples. Preserve
worker budget checks before sampling and PostgreSQL lease/cancellation/deadline
validation afterward. Recovery batch delays remain independent explicit inputs.


PostgreSQL admission's `with_transaction_retry` constructor (0090) accepts an
explicit total-attempt limit, core backoff and application-owned Arc jitter source.
`new(pool)` still makes one attempt. Preserve private SQLx errors until the
known-abort classification, then sanitize through the existing AdmissionError
surface. Tokio time is used only outside the failed transaction for bounded
backoff; this adds no randomness or core dependency. Do not enable this policy
on other writers without auditing their full transaction/replay semantics.


Coordinator `with_transaction_retry` (0091) shares admission's known-abort loop
and explicit policy. Both acquire and renew repeat their full transaction;
renewal retains its expected fence. Recompute database time and durable owner
under the row lock, and preserve the normal no-lease outcome after takeover.

Ring preparation `with_transaction_retry` (0091) reloads durable state using the
original fence and visit budget after a known abort. Preserve rollback of all
credit/funded/cursor changes and return normal stale/blocked outcomes without
retry. Keep SQLSTATE through every SQL helper; pure decode/config failures remain
nonretryable domain errors. No extra quantum is earned by an aborted visit.

Claim `with_transaction_retry` (0091) retries only the original fenced request
and revalidates all gates. Keep the named unique-token constraint as the public
nonretryable DuplicateLeaseToken error, preserving raw SQLSTATE for other query
failures until classification. This loop creates no attempt marker or rate charge.


Attempt-start `with_transaction_retry` (0092) retains the original claim and
rechecks gates under normal locks after each known abort. Roll back marker,
attempt count, provider anchor/slot and shared-user slot together. Never convert
AlreadyStarted or an unavailable result into a fresh handler authorization.

Decline `with_transaction_retry` (0092) wraps one full unstarted release, including
bounded refund and audit, with original token revalidation. Keep the shared
reaper-facing release signature typed and its existing construction single-
attempt; never automatically replay a recovery batch with earlier commits.

Lease renewal `with_transaction_retry` (0092) retains token/attempt/duration and
rechecks database-time expiry and stored maximum lifetime each time. Never reset
the claim-time maximum during retry. Completion or expired authority returns
normal stale outcomes. Application operation timeouts, not handler_timeout,
bound database retry waits; the handler budget starts after committed start.


Terminal completion `with_transaction_retry` (0093) shares one policy across
success/failure aliases and started-cancellation acknowledgement. Classify raw
SQLSTATE before mapping to each public port's errors/outcomes. Retain the original
attempt, event and terminal state; never call application event encoders or
handlers from the retry loop. Preserve same-outcome receipt replay, success over
requested cancellation, and normal failure/acknowledgement cancellation gates.

Live retry `with_transaction_retry` (0093) retains the same job-attempt budget and
application delay while recomputing readiness from fresh PostgreSQL time on each
transaction. Distinguish transaction attempts from job attempts. Preserve pending
quotas, FIFO/credit and rate slots, and commit one permit release/version/audit.
Never resample WorkerDecisions retry delay or rerun a handler inside this loop.

Cancellation `with_transaction_retry` (0095) repeats discovery and the complete
locked transaction with the original command/event/scope. Keep raw SQL errors
through audit insertion, retain public sanitized errors and revalidate scope.
Started work requests cancellation; only unstarted work terminalizes immediately.

Expiry `with_transaction_retry` (0095) wraps only `expire_one`, shared by global,
partition, job and scoped entry points. Discovery remains single-attempt; never
wrap a bounded batch with retry because previous candidate commits survive errors.
Revalidate discovered identity and due/unleased state with fresh database time.

Handoff recovery `with_transaction_retry` (0096) configures its shared decline
repository, including expired-only revalidation. Discovery and the bounded pass
remain outside retry; never rescan or replay earlier candidate commits.

Started recovery `with_transaction_retry` (0096) retries only one discovered
candidate, recomputing readiness from fresh database time plus the original delay.
Preserve retry policy, token, identity and partial-pass semantics.

Terminal recovery `with_transaction_retry` (0096) configures one shared
per-candidate transaction for exhausted budget, insufficient retry window, leased
deadline and leased cancellation. Wrapper constructors forward policy to that
repository, then map existing public outcomes/errors after retry classification.
Do not wrap discovery or change terminal reason during backoff.

Outbox `with_transaction_retry` (0097) retries claim and acknowledgement as
independent single-statement implicit transactions. Keep the publisher outside
both loops. Claim retry may select a different currently claimable row; ack retry
retains the original delivery/generation and rechecks live expiry/publication.

Retention `with_transaction_retry` (0097) repeats the complete atomic bounded
pass with original class/window/limit/cursor/actor/reason. Reload database time
and rediscover the prefix per attempt. Returned counts/cursor belong only to
the committed attempt. Keep narrow retention locks and whole-pass audit rollback.

Queue hold/weight `with_transaction_retry` (0098) repeats the original desired
value and trusted command under partition/queue locks. Preserve raw SQLSTATE for
executed statements, but keep decode errors nonretryable even when legacy public
errors say Unavailable. Reload weight maximum and current value on every attempt.

Partition mode `with_transaction_retry` (0098) applies to both pause and drain
ports on the same repository. Reacquire the partition lock and recheck mode
exclusions on each attempt. Keep original desired state/actor/reason, and audit
actual current before/after values while preserving jobs and reservations.

Provider rate `with_transaction_retry` (0099) retains the original desired
interval and actor/reason. Reload current version, next slot and last-start
anchor under the partition lock, using fresh database time. Keep inspection
read-only/single-attempt and decode/config failures nonretryable.

Provider concurrency/unstarted `with_transaction_retry` (0099) repeats original
desired limits and actor/reason. Reload versions, limits and reservations under
the partition lock. Only the targeted policy version changes once per committed
actual change; inspection stays read-only without automatic retry.

Retry wake `with_transaction_retry` (0100) retains exact original scope/job and
observed lifecycle version. Repeat discovery and normal locked revalidation;
never refresh the expected version or authorize another retry cycle. Preserve
post-audit/write deadline guards and readiness-only mutation/audit semantics.

Partition/global provisioning `with_transaction_retry` (0100) validates the actor
before database work and repeats the original validated create-only policy/limit.
Keep insert/audit atomic and existing conflict comparison unchanged. Matching
rows preserve usage/mode/coordinator/queues without another creation audit.

Head/atomic queue repair `with_transaction_retry` (0101) preserves original scope,
verification budget and actor/reason. Reacquire writer locks and recount after
backoff; never reuse a prior correction. Retain head-only count equality and
atomic queue credit rules, bounded/incomplete/policy/allocator refusals and no-op audit.

Counter repair `with_transaction_retry` (0101) covers partition and global ports
independently. Keep original scope/budget/audit inputs, reacquire the proper writer
lock and recount after every abort. Retain current-limit refusals and mutate only
the selected scope; read-only reconciliation remains outside retry configuration.

Decision 0101 records the audited retry boundary for every current PostgreSQL
application writer, including delegated recovery and inherent setup/dispatch APIs.
When adding a durable writer or changing a boundary, update that coverage audit
and preserve a deliberate retry contract, private SQLSTATE classification and
meaningful rollback/race evidence. Read-only reconciliation/inspection and schema
migration tooling remain outside this opt-in application-writer policy.


Shared user-rate HTTP operations (0102) use `UserRateTarget`, not a surrogate
`ManagementTarget` partition. Keep namespace/tenant keys explicit in their paths
and typed extraction. Both constructor profiles must match actual registrations;
existing constructors do not silently acquire these operations. Authorize before
body validation and use the authenticated actor. Generate OpenAPI/base collection
requests from these handlers and maintain live workflows separately.


[0103](../../docs/decisions/runtime.md#decision-0103) adds a read-only partition
wake-advice port and PostgreSQL inspection implementation. Reuse the bounded
eligibility statement and shared blocker decoder; incomplete prefixes never
produce a time hint. A complete prefix's hint combines readiness/shared slots,
filters non-timed blockers and excludes opportunities at/after the deadline.
It cannot select a WDRR candidate or authorize execution. Runtime integration
requires explicit `PartitionWakeHints` and `run_with_wake_hints`; validate timeout,
floor and budget, preserve the original monotonic polling cap including read time,
and release dispatch locks before hint reads. Earlier continuation scans remain
prompt; hints can shorten only their already configured consecutive-scan pause.
Pools validate all lanes before starting. Preserve legacy polling entry points.


Decisions 0104/0105 add `MemoryProjectionCache` over explicit read-only sources.
Keep serialized-body entry/capacity bounds, local LRU/expiry and source timeouts
explicit. No mutex may span await; source errors must remain errors and valid
oversized source values must succeed uncached. Keep clock generations across
clear/regression so older fills cannot repopulate memory. Existing authenticated
HTTP ports remain uncached unless an application explicitly changes composition.
Core `MonotonicClock` supplies elapsed local residency only; SQL scheduling retains
PostgreSQL time. No new library may install a runtime, clock or cache globally.


0104's opt-in Redis layer uses an application-configured redis-rs client, a fixed
single-key PTTL/STRLEN/GET Lua read and atomic SET PX writes. Keep byte/TTL checks
before body transfer and envelope validation after it. Redis hits promote into
L1 without extending either remaining expiry or the configured L1 TTL. Preserve
explicit provenance, source errors and uncached success on cache-write failure.
Connection acquisition/creation are bounded; discard failed/cancelled connection
handles. No KEYS/SCAN/FLUSHDB, implicit HTTP caches, retries or background rebuild.
Refresh counts a stored result once if either cache accepts it, and source absence
removes only exact entries. Publication races grant no monotonic current view.


The explicit `CachedPartitionWakeRepository` (0104) implements only advisory wake
inspection. Preserve original database timestamps and typed source errors; source
timeout maps to Unavailable. Its observation method retains provenance while the
core advisory port intentionally omits it. Applications must explicitly compose
0103 hint-enabled runners. Do not add authoritative interfaces or implicit HTTP
caching. PostgreSQL/runtime/SQLx dependencies for real source/running integration
remain dev-only in the cache crate; production graph stays inward on core.


0106 adds the default-disabled runtime `telemetry` feature over `tracing`.
`RuntimeMetricsLayer` accepts an application Meter and explicit validated buckets;
never install a subscriber/provider/exporter globally in the library. Record only
six fixed exact-name/target operation labels and no fields/events. Duration is
closed-span lifetime, including dropped/error futures, not durable outcomes or
provider transport latency. New handler/outbox/retention spans instrument their
bounded futures without entered guards across await; keep existing timing and
failure policy unchanged. Install the metrics layer once per subscriber. SDK and
exporter dependencies belong in examples/tests, not normal library dependencies.


0106's `runtime_telemetry` example explicitly owns metrics/trace SDK providers,
scoped subscriber, fixed synthetic resources, exporter timeouts/retry/queue choices,
flush and shutdown. Keep SDK/OTLP/stdout/bridge dependencies dev-only. The example
must call real runtime entry points through finite synthetic ports, not emit fake
runtime spans or authorize jobs. Preserve sanitized teardown failures. Collector
name/resource translation must match actual exposition and dashboard queries;
management scrapes remain independently authenticated and application-configured.


0107's core reporting ports carry bounded versioned UTF-8 audit records, explicit
logical source/destination identities and generation receipts. Core parses no JSON
and AuditRecord Debug omits content. Sink duplicates must compare immutable data
and refuse conflicts. The schema now atomically captures new audits and freezes
old history under a writer barrier. Create-only binding and bounded backfill now
use the reporting singleton lock, independent of scheduling locks. Claim/ack now
implement the core export port. Preserve invoker privileges, schema-qualified
capture, transactional failure and the immutable historical checkpoint on replay.
Do not turn audit IDs into a live advancing export cursor or call sinks under
source writer locks. Reporting never authorizes execution or removes source audit.

Reporting configuration and one backfill transaction support explicit known-abort
retry. Retain the original actor/reason, identity and limit; recheck the binding
and reload the checkpoint after each abort. SQL errors retain raw classification;
decode/identity errors do not retry. Preserve captured/acknowledged intents through
ON CONFLICT, keep lookahead unprocessed, and never reset or extend the frozen bound.

Reporting claim/ack use independent known-abort transaction retries, never a sink
retry. Claim checks identity, locks one unpublished row with SKIP LOCKED, serializes
only `audit_reporting/sql/record_v1.sql`'s closed allowlist and installs its lease
after serialization. Keep SQL byte-cap suppression before network transfer and
refuse invalid timestamps or oversized data without a generation change. All
BIGINT values are decimal strings; UTC timestamps have six fractional digits and
years 0001–9999. Future columns require explicit versioned contract review. Ack
retains the original receipt, locks its row and rechecks live database-time expiry;
same-generation committed receipts repeat without another write.

`AuditReporter` composes the core export repository and an application AuditSink.
One operation timeout covers one bounded backfill/claim/store/ack step; committed
earlier work remains durable after later failure. Keep positive explicit busy,
idle and retry delays; incomplete backfill requires the busy delay even if claim
is idle. Stop/closed channels prevent new steps and drain the current timeout.
Only unavailable/timeout or lost-lease observations retry in the runner; source
corruption/identity/size and sink conflict/version refusals return. Fixed skip_all
reporting spans expose no identities/bodies and are not added to 0106's six metric
labels. The application reference sink now lives under examples/support, outside
normal library dependencies. Its separate-store fixtures prove durable acceptance
and replay. The standalone command owns explicit startup and shutdown; its live
workflow and independent CI job verify actual command composition.

Keep the reference sink insert-or-compare: schema version, exact timestamp and
opaque bytes must match under the stable source/audit-ID key. It must not UPDATE
duplicates or grant runtime UPDATE/DELETE. Set synchronous_commit locally for
acceptance, preserve application ownership of actual durability/restore policy,
and keep unavailable/unknown commit outcomes replayable. It is not an HTTP API or
an implicit backend. Do not hold source locks while calling it.

The audit_reporting example keeps migration, sink initialization, audited binding
and export in separate explicit commands. Require all configuration rather than
invent deployment limits; do not log configuration/identities or raw SQL errors.
Bound connection acquisition, statement/administrative operations, export steps
and both pool closes. SIGINT/Unix SIGTERM must request stop and await bounded
drain. Signal support remains a dev dependency feature, not a normal library
requirement. Applications own role provisioning and actual store isolation.
