# Non-authoritative cache projections

This optional member currently provides exact projection keys, typed values,
repository-backed source composition, bounded provisional candidate views and
working L1 storage with expiry, version floors, source fallback and bounded refresh.
Opt-in Redis storage/composition, PostgreSQL-backed recovery and explicit cached
wake advice are implemented under [decision 0104](../../docs/decisions/runtime.md#decision-0104).
Exact hashed storage identities now separate deployments/families/scopes/pages.
The default build has no Redis client. Enable the `redis` feature to compose L2.

`ProjectionRepositories` composes the existing PostgreSQL-backed inspection ports
without depending on SQLx or PostgreSQL itself. Families cover four versioned
policy controls, partition health, active-queue pages and bounded wake advice.
Each load has its own observation. Keys retain exact partition/shared-user scope,
page cursor and limit, or wake budget. Missing source rows and sanitized source
errors are preserved; malformed values are rejected before further processing.

Candidate hints are derived only from a validated bounded queue page. Locally
ready pending/retry heads exclude held, leased, future and expired heads. The
result is not `PreparedHead`; it does not check rates, WDRR credit, cursor order,
current fences or execution budgets. All actual claims must still use fenced
PostgreSQL traversal and revalidation. Stored diagnostic counts/credit are
observations and cannot be used as writable scheduling state.

Applications authorize the exact target before loading projections and explicitly
communicate stale-observation semantics. No existing management constructor,
durable writer or runtime implicitly depends on this member. Serialization/hashing helpers are isolated here alongside the core dependency;
core itself remains dependency-free. No SQLx client is installed. The Redis client is opt-in. Tokio timers bound source
and Redis operations in the optional cache member; core remains independent of async-runtime dependencies.


`ProjectionCodec` now encodes all seven value families in closed version-one
envelopes tied to `ProjectionIdentity`. Construct it with an explicit
`CacheEntryLimit` (1 byte to 1 MiB); bounds apply before decoding and during
serialization. Wide integers are decimal strings; timestamps are signed decimal
nanoseconds from Unix epoch, preserving negative and sub-microsecond values.
Envelopes, tagged values and their records must be JSON objects. Family,
mode, scope, status, blocker and job state labels must be strings.
Partition health must include each blocker from its observed gates exactly
once. Positional arrays, unknown or duplicate fields, unsupported versions, wrong deployment,
key or family and invalid typed observations return sanitized errors. Encoded values
contain no payload bodies, credentials, audit actors or mutation tokens.
The compiled public example shows the round trip. The codec grants no freshness proof or execution authority.


## L1 composition and operation

`MemoryProjectionCache` takes an authorized `Arc<dyn ProjectionSource>`, one shared
`Arc<dyn MonotonicClock>`, a codec and explicit `MemoryCacheSettings`. The compiled
`read` example shows composition. The source normally uses existing PostgreSQL
inspection ports through `ProjectionRepositories`. Run calls within a Tokio timer
context. The implementation starts no cache retry/rebuild loops and holds no memory-cache mutex
across a source await. Source timeouts are cooperative and independent of the
injected expiry clock; source implementations must not block the executor.

Choose positive entry capacity, serialized entry bytes, TTL and source timeout.
Capacity times entry-byte limit bounds resident serialized bodies, with additional
bounded map/key/LRU metadata and transient encode/decode/source allocations. Source
projections retain their own core page limits. This is not a total process-memory
budget. Entries are evicted by local LRU; expiry cleanup is lazy and bounded by
configured capacity. No deployment sizing defaults are supplied.

`read` reports `Source` or `Memory` provenance. Direct source results have no TTL;
cache hits report positive remaining residency. TTL starts after the source result
is encoded for insertion, and expires at the exact local deadline. Source latency
is not included in residency: this is not an observation-age guarantee. Policy
versions/source timestamps remain visible, and cache publications may race. For a
known policy change, use `ProjectionRequest::with_minimum_version`; old cache data
misses and an old source version returns `SourceVersionTooOld`. Health, queue and
wake observations have no single version floor.

Cache misses, loss and expiry reload the configured source. Missing rows are not
negative-cached. Source errors, invalid observations, timeouts and cancellation
produce no successful fabricated observation or late background fill. A valid
source value too large for the codec is returned uncached. `clear` invalidates
only this process's entries and older in-flight fills; a backward clock reading
also invalidates them. Generation exhaustion disables publication conservatively.
No action here mutates durable scheduler state.

`refresh` takes an explicit list of exact requests and `ProjectionBatchLimit`
(1–1000). Oversized lists fail before any read. It bypasses cache hits, reads
sequentially and reports attempted/stored/uncached/missing counts. Attempted
includes a failed source request; earlier cache writes survive a later failure.
Missing source rows remove only the exact local entry. Refresh is not an atomic
snapshot, global enumeration or scheduler reconciliation. After cache loss,
ordinary reads or refresh rebuild the L1. Redis and cached wake advice are explicitly
composed as described below; existing runtime/HTTP constructors continue using their
explicit supplied ports.


## Opt-in Redis composition

Enable `wdrr-scheduler-cache`'s `redis` feature and call
`MemoryProjectionCache::with_redis_store` with an `Arc<RedisProjectionStore>`.
Its compiled example shows explicit settings; applications construct the
redis-rs `Client` with their endpoint, credentials and chosen TLS features.
Default library builds do not acquire a Redis dependency. No process-global
client, environment-variable discovery, reconnect loop or cluster/Sentinel
routing is installed.

`RedisCacheSettings` requires explicit TTL, read timeout and write timeout. TTL
must be at least 1ms and is floored to whole milliseconds; timeouts include waiting
for the single serialized connection and creating it when necessary. Read/write
failures and cancellation discard the in-flight local connection handle. The
redis-rs client owns its connection driver. These cooperative budgets do not
make blocking source implementations safe.

Reads proceed L1 → Redis → configured source. Exact-key Lua PTTL/STRLEN/GET reads
refuse missing, nonexpiring, nonpositive, overlong-TTL or oversized values before
returning the body. Wrong-type/script/connection failures fall back. Bounded
closed-envelope decoding and minimum policy versions still apply. The bound
assumes the configured Redis endpoint executes this fixed script; it is not a
hostile RESP-server parser limit. A full operation-time deduction plus a 1ms
precision guard makes returned Redis residency conservative.

Redis hits expose `Redis` provenance and promote into L1 for at most the smaller
of configured L1 TTL and remaining Redis expiry, including promotion time.
Promoted entries retain a separate monotonic Redis deadline even if the
application clock has coarse resolution. Direct
source fills can have different configured L1/Redis residency; matching versions
or positive TTL never prove current counters, policy or eligibility. Successful
source results remain successful even if Redis reads/writes fail. Valid oversized
source projections remain uncached. Refresh bypasses both read layers and counts
stored when at least one accepts the value; missing source rows invalidate only
the exact entries in both layers. Concurrent publications/removals can race.

Redis writes use atomic SET PX. `RedisProjectionStore::remove` deletes only one
explicit hashed identity. `MemoryProjectionCache::clear` remains local only and
invalidates prior L1 fills; it does not globally flush Redis. Ordinary source
misses and bounded refresh rebuild lost entries. See the
[cache runbook](../../docs/operations/cache.md) for loss/outage/upgrade procedure.

Local validation (Docker required for ignored fixtures):

```sh
cargo check -p wdrr-scheduler-cache --lib --no-default-features
cargo nextest run -p wdrr-scheduler-cache --all-targets --features redis --run-ignored all --test-threads 2
cargo test -p wdrr-scheduler-cache --features redis --doc
cargo clippy -p wdrr-scheduler-cache --all-targets --features redis -- -D warnings
```

These are bounded functional fixtures, not representative workload validation.


## Explicit cached wake advice

`CachedPartitionWakeRepository::new(Arc<MemoryProjectionCache>)` implements only
the advisory `PartitionWakeInspectionRepository`. Supply it explicitly to runtime
`PartitionWakeHints` and `run_with_wake_hints` on a runner or pool. Its `observation`
method retains `Source`/`Memory`/`Redis` provenance and remaining residency. The
core wake port returns only the typed hint, as an intentional advisory exception
to full-provenance reads. Original PostgreSQL observation/opportunity timestamps
are unchanged; the wrapper does not advance them using process wall time.

Stale hints can miss a new opportunity or changed blocker. Normal PostgreSQL
polling still bounds every wait, including hint-read time. Incomplete/no-time
hints and source errors retain polling. Typed source errors remain typed errors;
a source timeout maps to `Unavailable`. No ring/claim/start port is implemented
by this wrapper, and no existing authenticated inspection route becomes cached.
Applications retain normal fence/token/hold/FIFO/rate/lease checks.

Three integration fixtures compose PostgreSQL and Redis. They prove all seven
source families can refill both layers without modifying durable state, policy
floors bypass stale versions, outage falls back to source and source failure stays
failure. Real holds/FIFO/fences/start checks refuse execution despite stale ready
advice. Continuous sequential and pooled runners preserve polling/shutdown under
far-future L1/Redis advice and Redis loss without leasing the future head. These
use PostgreSQL/runtime only as dev-dependencies; production cache dependencies
remain inward on core. They establish functional behavior, not a deployment SLO.
