# 0104 — Recoverable non-authoritative cache projections

Status: Implemented; deployment sizing and load acceptance remain separate.

## Context

M0.08 and M5.07 require recoverable cache projections, not merely a statement that
Redis is optional. PostgreSQL already exposes bounded policy, health, queue-page
and wake reads. Redis dependencies must not become mandatory for core, durable
writers or runtimes. Cached observations can become stale and must never become
a second queue, WDRR ring, lease store or source of rate/capacity authority.

## Decision and dependency boundary

Add an optional `wdrr-scheduler-cache` workspace member depending inward on core.
Default features provide bounded L1 caching; an explicit `redis` feature adds
L2. Neither core, PostgreSQL, runtime nor management depends on this member.
Applications compose its repository-backed source from existing inspection ports.
No source files move. This boundary isolates client/serialization dependencies,
cache resource budgets and loss/rebuild tests from durable scheduling.

Support seven exact projection keys: provider rate, scoped-user rate, provider
concurrency, unstarted capacity, partition health, bounded active-queue page and
bounded partition wake advice. Page cursors/limits and wake budgets participate
in identity; shared user keys retain provider/tenant/namespace scope. Configuration
covers the four already versioned policy controls. Initial application/provisioned
scheduling constants remain PostgreSQL-validated and are not inferred from cache.

Keep typed projection values and a separate provisional candidate-hint view of
active-queue pages. Candidate hints contain locally ready, unheld pending/retry
head identity and ring position at the page observation. They do not check shared
rates, credit, handler budget or a coordinator fence, and are not `PreparedHead`.
They cannot reorder or replace the strict persisted traversal. Queue summaries
may expose stored diagnostic credit/counts; they cannot own or mutate that state.
Read families have independent observations, never a cross-read atomic snapshot.

## Bounds, clocks and freshness

L1 has explicit positive entry capacity and TTL. Serialized entries have an
explicit byte bound under a structural 1 MiB ceiling. Read/source/write timeouts
and rebuild batch limits are explicit; no deployment defaults. Validate bounded
vectors and exact key/family before cloning/encoding. A clock interface supplies
local monotonic elapsed time for memory expiry and deterministic tests; durable
readiness, slots and leases continue to use PostgreSQL time. Backward local clock
observations invalidate memory entries. An application clock never authorizes work.

Results expose PostgreSQL/L1/L2 provenance and remaining cache residency where
applicable. TTL bounds cache residency, not current-state correctness or a global
replication-lag SLO. Actual source observation times and durable policy versions
remain visible. For versioned policy keys, a caller can require a positive minimum
version: older cache entries are misses, and an older authoritative-source result
is refused rather than presented as satisfying that floor. Matching versions do
not prove that live counters or unrelated fields are current. Cache publication
can race; no linearizable or monotonically current management view is promised.

Do not silently install cached repositories behind existing HTTP inspection
constructors. Applications authorize the exact scope before cache access and
explicitly present stale-observation semantics in their own views. Only an
explicit wake-source wrapper may implement the existing advisory wake port:
0103 still bounds all waits by normal PostgreSQL polling and revalidates every
claim/start. Redis advice never suppresses the authoritative walk.

## Storage, fallback and rebuild

Use a versioned bounded wire envelope with exact-key identity and typed decoding.
Canonical length-preserving key encoding and a deployment-specific namespace
separate databases/scopes/pages. Hash cache keys so raw user/job identities are
not printed in Redis key names. This is not encryption or authorization; cached
observations remain protected application data. Store no payload bodies,
credentials, mutation tokens, audit actors or outbox bodies. Failures are sanitized.

L2 uses atomic value/expiry operations and positive expiry. Missing, expired,
wrong-key/family/version, malformed, oversized or unavailable cache entries fall
back to the configured PostgreSQL-backed source. A cache outage/write failure
cannot turn a successful source read into a scheduling/storage failure. Source
errors are never fabricated as successful or empty data. Do not negative-cache
absent keys. Memory/backend cleanup affects only this adapter's exact entries;
never use Redis `KEYS`, unbounded `SCAN`, `FLUSHDB` or scheduler-state deletion.

Explicit refresh/rebuild processes at most an application-supplied bounded list
of exact keys, bypasses cache reads, and reloads source values sequentially. It
preserves earlier cache-only refreshes if a later source fails and reports bounded
progress. No durable writer/outbox transition is required to use or rebuild the
cache. After loss, ordinary misses or explicit refresh reconstruct entries from
PostgreSQL; operator Redis-key maintenance is not a recovery dependency.

## Version-one identity and encoding

A storage key is `wdrr-cache:v1:<SHA-256 deployment namespace>:<SHA-256 key>`.
The exact key is a canonical JSON array containing a version/family tag and
ordered typed identity components, including shared-user scope and read bounds.
Arrays avoid map-order feature differences and preserve opaque UTF-8 component
boundaries. The deployment namespace is explicit, nonempty, NUL-free and at most
255 bytes. Hashing uses the existing repository SHA-256 dependency; no credentials
or raw identifiers appear in the storage key.

The version-one envelope contains required `schema`, `identity` and `value`
fields, with closed typed family data. Reject unknown/duplicate fields and unknown
families/versions. Wide integer fields use canonical decimal strings; source
`SystemTime` values use signed decimal nanoseconds from Unix epoch, preserving
pre-epoch and sub-microsecond observations. Rate intervals retain normalized
microsecond strings. Entry limits are explicit positive bytes up to 1 MiB, applied
before decoding and during bounded serialization. Optional-crate serialization
helpers leave core without serialization derives/dependencies.

## Acceptance checklist

- [x] Optional member, exact typed keys/values/source and public consumer checks.
- [x] Monotonic clock, validated bounds, L1 expiry/eviction/provenance/version-floor
  behavior, source/error handling and bounded refresh tests.
- [x] Versioned bounded codec and exact namespace/key/family validation.
- [x] Opt-in Redis adapter with real expiry/loss/corruption/outage/rebuild tests.
- [x] Advisory wake integration retains 0103 polling/fencing under cache loss.
- [x] PostgreSQL composition, operations/upgrade guidance, CI/default/all-feature
  checks, dependency-boundary audit and milestone evidence.

## Consequences

The cache can reduce read traffic while all accepted work and scheduling state
remain recoverable in PostgreSQL. Cache loss can increase reads or latency but
cannot lose work or grant execution authority. This does not implement reporting
history export, observability histograms, deployment acceptance or the rest of
the main inventory. Dedicated load execution remains deferred under
[0094](0094-main-implementation-before-load-validation.md).

Related: [baseline cache responsibilities](0001-architecture-decisions.md#3-postgresql-and-redis-responsibilities),
[workspace boundary](0023-cargo-workspace-boundaries.md),
[wake advice](0103-bounded-dispatch-wake-hints.md),
[active design](0002-wdrr-scheduler-design.md).

## Current implementation evidence

The initial source foundation depended only on core. Public consumer tests exercise
all seven families, all user-rate scopes, exact page/wake budgets, missing/errors,
bounded candidate selection and malformed scope/family/page/version data. Source
composition invokes only existing read ports and preserves their errors/absence.
Policy versions remain visible, while non-policy values expose no single policy
version. Candidate derivation preserves the original page and excludes held,
leased, future and expired heads. Physical caching was pending at that foundation
boundary; L1 and opt-in Redis evidence now follow below.

Exact hashed projection identities are now implemented and tested against an
independently computed digest vector, deployment/family/scope/cursor/budget
separation, opaque UTF-8 boundaries and sanitized invalid-namespace errors. Value
encoding, L1 and opt-in Redis storage are now implemented.

The codec now round-trips all seven typed families through closed remote field
definitions inside the optional member. It preserves signed nanosecond timestamps,
nullable metadata and wide decimal policy/count fields, rejects unknown/duplicate
fields, and revalidates exact family/scope/page/health/wake invariants on decode.
Bounds apply before parsing and through a bounded writer, including exact-size
boundary tests. Public codec examples compile. Eighteen consumer checks cover
codec, identity and source behavior at that boundary. L1 evidence follows below.
The implementation uses [Serde remote derives](https://serde.rs/remote-derive.html)
and the repository-pinned [SHA-256 API](https://docs.rs/sha2/0.10.9/sha2/), without
adding serialization dependencies to core.


The clock/settings contract (`1318b02`) and L1 implementation (`bca4519`) now add
source/memory provenance, positive remaining residency, exact expiry, bounded LRU,
known policy-version floors and sequential bounded refresh. Fourteen L1 consumer
checks cover hits/misses, source errors/missing/invalid data, oversized uncached
success, source timeout/cancellation, clock rollback/clear during in-flight reads,
expiry arithmetic overflow and partial refresh. Three explicit settings/request
checks and an external core clock test also passed. At the L1 checkpoint, the cache suite contained
35 consumer checks and two compiled examples. Workspace all-target/all-feature
check and Clippy passed; the core normal dependency tree remains empty. Tokio
source-read timers are isolated in the optional member. No PostgreSQL, Redis or
load execution is claimed for L1-only validation. Redis integration evidence is
recorded below; final PostgreSQL/advisory integration evidence follows it.


## Redis integration contract

The opt-in `redis` feature supplies `RedisProjectionStore`, accepting an
application-configured redis-rs client and explicit TTL/read/write budgets. No
credentials or connection URLs enter errors or diagnostics. TLS features are
selected by the application. The adapter targets one application-configured
Redis endpoint; no automatic cluster/Sentinel discovery is implied.

Read one exact hashed identity through a fixed bounded Lua script: inspect PTTL
and STRLEN, refuse missing/nonexpiring/nonpositive/over-budget entries, and return
GET plus TTL atomically only for a bounded body. This avoids transferring an
oversized stored string merely to reject it locally. Read timing subtracts the
whole local operation and a millisecond precision guard from returned residency.
The script contains no loops or enumeration. The controller still validates the
closed envelope, family, exact identity, scope and optional policy version floor.
This bound assumes the configured Redis endpoint executes the fixed script; it
is not a generic hostile RESP-server parser limit.

Writes use one SET with positive PX expiry, flooring the explicit TTL to whole
milliseconds without extending it. Sub-millisecond TTL settings are refused for
Redis. Delete affects only one exact adapter identity. Operations have cooperative
budgets including connection acquisition/creation. Reuse one lazily connected,
serialized multiplexed connection; errors/timeouts discard its local handle for
a later fresh connection, with no application reconnect loop or unbounded request
queue in this adapter. Redis-rs owns its internal connection driver.

An explicitly composed L1/L2 controller reads memory, then Redis, then source.
Redis hits expose Redis provenance and promote into L1 for at most the smaller
of remaining Redis residency and configured L1 TTL, including promotion time.
Cache faults/invalid values are misses; source errors remain errors. Source fills
may publish both layers without making cache-write success a source-read condition.
Clear invalidates only L1; explicit exact-key Redis deletion is separate. Refresh
bypasses both read layers, reports stored if at least one layer accepted a valid
source value, and removes exact entries for a missing source row. Publication may
race and creates no monotonic management view. Existing HTTP/runtime entry points
remain unchanged until an application explicitly composes the advisory wrapper.

Implementation follows [redis-rs async connection configuration](https://redis.io/docs/latest/develop/clients/rust/connect/),
[Redis EVAL](https://redis.io/docs/latest/commands/eval/),
[PTTL](https://redis.io/docs/latest/commands/pttl/) and
[SET PX](https://redis.io/docs/latest/commands/set/). Real fixture tests must prove
exact expiry, nonexpiring/oversized/corrupt/wrong-identity refusal, exact-key loss,
outage fallback and bounded source rebuild before final cache acceptance.


## Redis implementation evidence

Contract `f1b5b82`, storage adapter `8ebad26` and L1/L2 composition `6a9ca8e`
implement the opt-in exact-key layer. Operating guidance, the cache runbook and
independent CI feature gates are in `21b0136`. The feature is default-disabled;
normal default cache dependencies exclude Redis and core retains no normal
dependencies. No existing crate acquires a cache dependency.

The exact CI nextest command ran locally with two test threads: 44 checks passed,
none skipped, including seven disposable Redis 7.4 fixtures. Nine Redis-specific
checks cover settings/precision, silent endpoint timeout/no automatic retry,
bounded exact storage and deletion, persistent/oversized/wrong-type/expired/
wrong-identity/corrupt data, operation outage/reconnect, both L1 promotion bounds,
version floors, source errors, exact loss, missing-row eviction, bounded rebuild,
partial refresh and Redis-only publication when L1 cannot store. Successful source
values remain successful during cache failure and oversized values remain
uncached. Three compiled examples, workspace all-target/all-feature check and
Clippy, default library compile, format and workflow YAML parsing passed. Hosted
CI execution is not claimed.

The initial Redis rebuild fixtures used an explicit synthetic source. Final
PostgreSQL-backed source/recovery and advisory wake evidence now follows below.
The broader main implementation remains open; load stays deferred under 0094.


## Cached advisory wake composition

`CachedPartitionWakeRepository` is an explicit wrapper around an application-owned
`Arc<MemoryProjectionCache>`. Its observation method returns full cache provenance;
its implementation of the existing advisory `PartitionWakeInspectionRepository`
returns only the original typed wake snapshot. This intentional advisory-only
projection does not implement authoritative ring, claim or start ports and is
never installed by existing constructors. Applications opt in by supplying the
wrapper to 0103 `PartitionWakeHints` and `run_with_wake_hints`.

Preserve the original database observation/opportunity timestamps without
advancing them with a process wall clock. Cached advice may be stale or miss a
new gate/opportunity; 0103's original polling deadline, bounded read time, minimum
yield and current PostgreSQL revalidation remain mandatory. Incomplete/no-time
advice retains polling. Source absence stays absent, source inspection errors
retain their typed meaning and source timeout maps to sanitized Unavailable.
No cache absence or failure becomes execution authority or a fabricated hint.

Functional acceptance must compose the public wrapper with runner/pool timing,
shutdown and stale/error cases, then compose real PostgreSQL sources with L1/Redis
loss, stale policy/queue observations, exact version floors, bounded refresh and
fenced claim/start. These integration tests may depend on PostgreSQL/runtime as
dev-dependencies of the optional cache member. No production reverse cache edge
or implicit HTTP cache is permitted; default/Redis compile gates must still prove
the production dependency boundary. Dedicated load execution remains deferred.


## Final integration evidence

The advisory contract (`84bd9f8`) and wrapper (`4655560`) preserve original
database timestamps, exact partition/budget identity, incomplete/missing/error
semantics and full-provenance observations. Real PostgreSQL/Redis checks
(`a5fc25c`) compose all seven source families, preserve durable JSON state across
cache reads/loss/rebuild, enforce known policy floors and retain source errors
when both Redis and PostgreSQL are unavailable. Real held queues, non-head jobs,
wrong coordinator fences and held attempt starts are refused despite stale ready
advice. Correctly released/current FIFO work can claim and start only through the
normal PostgreSQL ports; a repeat start returns AlreadyStarted.

Continuous runtime composition (`c597fd0`) checks sequential and pooled runners
with far-future L1/Redis advice and Redis loss. Both return to authoritative polling
and shut down without leasing or starting the future head. The fixture's broad
5-second guard is a functional deadlock check, not a latency/SLO measurement.
Operations/conventions are updated in `1c326c4`; test-only PostgreSQL/runtime/SQLx
edges do not enter production dependencies.

The exact CI cache command passed locally: 50 checks across ten binaries, none
skipped, two test threads, including ten Docker-backed Redis or compound
PostgreSQL/Redis fixtures. Workspace all-target/all-feature check and Clippy,
seven workspace doctests (four cache examples), independent default cache compile,
production dependency/feature audit, format, changed Markdown links and workflow
YAML parsing passed. Hosted CI and final whole-project validation remain separate.
M0.08/M5.07 cache implementation is now present, and 0105's core clock boundary is
consumed by real L1 expiry. No dedicated load fixture ran, and no workload/SLO,
production performance or deployment acceptance is inferred from these checks.
