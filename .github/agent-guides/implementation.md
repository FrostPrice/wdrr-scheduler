# Implementation guide

## Repository reality

`wdrr-scheduler-core` has typed IDs, WDRR configuration bounds, versioned job
contracts, fence and retry values, structural provider and worker timing
limits, a scoped-user rate value, outbox body-size validation, and admission,
handler, and publisher ports. `HandoffLimits` validates unstarted capacity and
the initial lease budget but does not enforce a lease. `WdrCredit` implements
pure queue-local credit transitions with reference tests, not a durable claim
path. `wdrr-scheduler-postgres` applies the first versioned schema and
implements idempotent admission and read-only partition and user-queue
inspection. Admission requires explicitly provisioned capacity and partition
policy rows. The PostgreSQL crate now creates initial partition policies with
validated values and a transactional audit record. It also creates the
singleton global capacity limit with a global audit entry. A PostgreSQL
coordinator adapter acquires and renews partition leases with monotonic
fences. It also persists bounded, fenced ring preparation visits; this path
returns provisional candidates. A separate fenced claim transaction rechecks
the candidate, debits cost, reserves capacity, and creates an unstarted job
lease. Fenced attempt start now records its marker and both rate slots.
Prompt prestart decline releases unstarted reservations and refunds bounded
credit; a bounded reaper recovers expired unstarted handoffs. Started attempts
can renew their lease within the claim-time maximum. Successful completion
and terminal failure now advance FIFO and counters with transactional outbox
events. A PostgreSQL outbox dispatcher claims one event, invokes an application
publisher outside its claim transaction, and acknowledges with a generation
fence. A bounded reaper expires unleased pending and retry-wait jobs with
FIFO, counters, audit, and outbox in one transaction. Expired started leases
with remaining budget can enter `retry_wait`; exhausted attempts can fail with
FIFO, counter, and outbox updates. A leased deadline reaper expires started or
unstarted claims after their leases end. Application cancellation now
terminalizes unleased jobs and marks leased jobs with a durable request.
Leased cancellation requests terminalize after lease expiry through a bounded
reaper. A started worker attempt can schedule a fenced retry while its lease
is current, preserving the FIFO head and releasing in-flight capacity.
`wdrr-scheduler-runtime` now runs the one-event PostgreSQL dispatcher in a
stoppable Tokio loop with bounded per-dispatch time. It also executes one
already claimed job through fenced attempt start, handler timeout, and
durable completion or retry. A cancellation request racing with prompt
decline keeps the job leased for terminal recovery. Its bounded partition
dispatch step acquires a coordinator fence, prepares a limited ring walk, and
claims at most one candidate for a caller-supplied ready worker and unique
token. A scan-budget result means continue promptly. The sequential partition
runner now polls this step and executes a claim through one ready worker lane;
it limits consecutive immediate scans and accepts a caller-owned token source.
When shutdown is observed after a claim returns, the runner declines that
unstarted claim before exiting; a decline error leaves the durable lease for
recovery.
The recovery runner now polls bounded lifecycle adapters for expired handoffs,
unleased and leased deadlines, exhausted and retryable started leases, and
leased cancellation requests. The application supplies reason-specific
outbox events and retry policy.
Insufficient retry-window recovery now terminalizes an expired started lease
with remaining budget when the caller's delay cannot fit before its deadline.
An audited user queue hold adapter now blocks and releases one FIFO without
changing its quota, order, or current leases.
Application cancellation now terminalizes an unstarted lease before any
provider call is authorized; started leases retain a durable request.
The live started worker acknowledges a request after a non-success result;
confirmed success records success, and timed-out calls remain for recovery.
Read-only queue reconciliation now compares one stored FIFO head and pending
count with a caller-bounded active-job sample. It does not repair state.
A separate read-only partition check compares
pending, in-flight, and unstarted counters with a bounded sample of active
jobs. A separate bounded global capacity check compares its pending counter
with active jobs across partitions.
An audited command can repair that queue's head when a locked, bounded check
confirms the pending count is exact. An audited counter repair adapter now
corrects one partition's pending and lease counters or global pending capacity
after an exact bounded recount under normal writer locks. It refuses budget
exhaustion and counts above current limits. An atomic user-queue repair adapter
now corrects the FIFO head and pending count together under partition and queue
locks. It preserves credit for a
counter-only correction and resets credit when the head changes. Broader
reconciliation remains open.
Application-issued expiry now targets one stable job ID or a bounded pass of
due unleased work in one partition. Both use the existing expiry transaction
and record caller actor and reason. Single-job retries return the original
expiry delivery; partition passes can retain earlier commits after a later
error. Neither command expires leased work.
Audited partition pause/resume now updates active or paused mode under the
partition lock, refusing draining mode. Audited queue weight updates take the
partition and queue locks, validate the current maximum, and preserve earned
credit and funded visits. Both retain jobs, leases, counters, and rate slots.
Job inspection now returns stored lifecycle, FIFO-head, and lease metadata by
ID. Per-job delivery inspection pages outbox metadata by transition version
with a 1–100 limit and database-time publication/claim observations. Neither
port returns payloads or mutation tokens, takes row locks, or repairs state.
Global unpublished outbox inspection now supports bounded timestamp/ID keyset
pages and a capped oldest-prefix health sample. Health counts explicitly report
completeness and do not estimate unsampled work. These reads use the existing
backlog index and neither claim deliveries nor expose mutation tokens.
Due `retry_wait` heads now resume directly through fenced preparation and claim
after database time reaches `ready_at`; no manual promotion is required.
Queue dispatch inspection now joins one stored head with partition capacity
and the resolved shared user-rate key in a single read-only statement. It
reports simultaneous blockers and credit metadata without authorizing dispatch.
Audited provider start-rate changes now preserve committed slots and the
persisted last-start bound, increment a policy version, and record before/after
values atomically. Attempt start records the anchor; a migration trigger supports
legacy start writers. Matching settings are no-ops. A separate read-only port
inspects provider rate policy. Exact shared user-rate setters and inspection
now follow decision 0102. Independent read-only and management HTTP constructors
use `UserRateAuthorizer` with exact typed shared keys and inspect/set operations.
Live fixture workflows verify scope/permission separation and authenticated audit.
Audited drain/resume now rejects new admission while accepted jobs continue
through fenced preparation, claim, retry, and attempt start. Stopping drain
cannot resume paused mode, and ordinary pause/resume still refuses draining.
Provider concurrency updates now version and audit the maximum under the
partition lock. Existing reservations can exceed a decreased ceiling; new
claims wait until usage falls below it. The unchanged unstarted cap is the
minimum accepted ceiling. Read-only concurrency inspection exposes limits,
counts, and version. An audited unstarted-cap setter now validates current
concurrency and existing unstarted reservations, increments a dedicated policy
version, and commits before/after audit. Busy decreases are refused. Read-only
inspection exposes this policy and counts. Claims now use the smaller of caller
and stored unstarted caps, so compatible writers safely retain older local
configuration after a durable cap update. Shared user-rate updates use exact
provider/tenant/namespace user keys, a retained start anchor and versioned audit.
Claim/start readers accept explicit later policy versions; upgrade readers before
enabling mutation. Existing initial version-one mismatches still refuse dispatch.
Partition health inspection now returns a database-time point observation of
stored counters, mode, rate slots, coordinator owner/state, and policy versions.
Active-queue inspection now pages positive pending-count queues by ring position,
including held queues and leased/retry-wait heads. It returns at most 100 queues,
uses one lookahead for continuation, and omits payloads and mutation tokens.
The dedicated inspection index includes held queues; the scheduling active-ring
index remains unchanged. Both reads use one statement and acquire no row locks.
Health is not reconciliation or a completed-drain certificate; page membership
can change between calls. Aggregate eligibility and oldest eligible age remain open.
A version-conditional retry-wake adapter now shortens one future retry head's
readiness to database time with atomic actor/reason and before/after audit.
It locks partition, queue, and job, revalidates identity and observed lifecycle
version, and refuses leased/terminal/non-head, cancelled, or expired work.
Already due retries are no-ops. It preserves lifecycle version/state, attempt
count, FIFO, credit, counters, leases, and rates. Paused/held gates remain intact;
claim and later retry transitions advance versions normally. This changes only
an existing retry delay; terminal replay and bulk retry remain open.
`PartitionPool` serializes local dispatch steps per partition through a shared
mutex covering acquisition, preparation and claim, with workers outside the mutex.
The dispatch timeout includes local mutex acquisition; PostgreSQL fencing remains
authoritative between pools/replicas. Different partitions use independent mutexes.
`PartitionPool` now supervises a fixed nonempty collection of existing runner
lanes with distinct worker IDs. Use the same coordinator owner for lanes sharing
a partition when concurrent dispatch is desired; distinct owners retain durable
lease contention. Stop signals and lane errors drain sibling workers before
returning. Dropping the run future requires durable recovery. Tokens remain
application supplied and globally unique; no intermediate job queue is added.
Explicit 0103 runner/pool wake hints now shorten eligible waits without extending
normal polling deadlines; legacy entry points retain configured polling.
The optional `wdrr-scheduler-cache` member now adds typed projection/source
contracts, bounded provisional candidate views and exact-key codecs under 0104.
Serialization/hashing dependencies are isolated here; core remains independent.
L1/Redis storage, expiry and rebuild remain in progress. Applications must
authorize exact targets before reads. Cache candidates never replace fenced
preparation, and existing runtimes/management constructors do not acquire a cache.
The optional `wdrr-scheduler-management` member isolates HTTP/JSON dependencies
and required application authorization from core, PostgreSQL, and runtime. Its
initial router implements the ten partition operations in decision 0071.
The `_with_jobs` constructors add the two scoped read routes in decision 0072
through a separate `ScopedJobInspectionRepository`; existing constructors retain
partition-only routes. `ManagementTarget.job_id` identifies the authorized job
and is `None` for partition operations. Literal constructors must supply it.
Applications supply exact operation/target authorization and authenticated actors;
HTTP bodies cannot override actor or scope. The `_with_job_controls` constructor
adds the explicit `WakeRetry` permission and `ScopedRetryWakeRepository` from
0073. Inspect the lifecycle version, then submit it with a reason; audit actor
comes only from authentication. Both routing discovery and the locked job lookup
constrain scope, sharing the existing retry-wake transaction. Never implement
HTTP mutation by calling a job-ID-only port after an ownership read. Other job
mutations and global HTTP routes remain open. Job and delivery scope predicates
belong in PostgreSQL, not a global lookup followed by application-side filtering. The delivery scope witness and
bounded history page share one statement; decode only the returned prefix.
The root manifest is a virtual workspace with no package. PostgreSQL
fixtures and integration tests live under
`crates/wdrr-scheduler-postgres/tests/`; core's public API and WDRR reference
tests live under `crates/wdrr-scheduler-core/tests/`. Runtime tests live under
`crates/wdrr-scheduler-runtime/tests/`. HTTP authorization and wire tests live in
`crates/wdrr-scheduler-management/tests/`; PostgreSQL remains a development-only
dependency there. Typed DTOs in management's `dto.rs`, parameters used by request
extraction, and handlers registered through Utoipa/Axum `routes!` are the OpenAPI
source of truth under decision 0074. Preserve authorization-before-body parsing
and runtime domain validation; schema attributes cannot enforce those rules.
Keep Utoipa dependencies and derives out of core, PostgreSQL, and runtime.
Regenerate `openapi.json` with
`cargo run -p wdrr-scheduler-management --example export_openapi -- --write`, then
run `python3 scripts/generate-management-collection.py`. Both files are generated;
edit Rust for contracts and the Python scenario builder for test workflows.
The export and collection `--check` modes are read-only CI drift guards.
`openapi_for(ManagementApiProfile)` documents the corresponding constructor;
`OPENAPI` retains the generated full snapshot for existing consumers.
The active design describes the target system beyond this foundation.
Inspect the current tree before assuming a binary or other repository path
exists.
Follow the [milestone plan](../../docs/0003-implementation-plan.md) for the
requested delivery stage.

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
the active design and [decision 0021](../../docs/0021-postgres-admission-schema.md).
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


[0103](../../docs/0103-bounded-dispatch-wake-hints.md) adds a read-only partition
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
