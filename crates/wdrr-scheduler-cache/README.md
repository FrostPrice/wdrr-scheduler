# Non-authoritative cache projections

This optional member currently provides exact projection keys, typed values,
repository-backed source composition, bounded provisional candidate views and
working L1 storage with expiry, version floors, source fallback and bounded refresh.
Redis integration and PostgreSQL-backed cache recovery evidence remain in progress under [decision 0104](../../docs/0104-recoverable-cache-projections.md).
Exact hashed storage identities now separate deployments/families/scopes/pages.
It does not currently install or provide a Redis client/cache backend.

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
core itself remains dependency-free. No Redis or SQLx client is installed. Tokio timers bound source reads in the optional
cache member; core remains independent of async-runtime dependencies.


`ProjectionCodec` now encodes all seven value families in closed version-one
envelopes tied to `ProjectionIdentity`. Construct it with an explicit
`CacheEntryLimit` (1 byte to 1 MiB); bounds apply before decoding and during
serialization. Wide integers are decimal strings; timestamps are signed decimal
nanoseconds from Unix epoch, preserving negative and sub-microsecond values.
Unknown/duplicate fields, unsupported versions, wrong deployment/key/family and
invalid typed observations are refused with sanitized errors. Encoded values
contain no payload bodies, credentials, audit actors or mutation tokens.
The compiled public example shows the round trip. The codec grants no freshness proof or execution authority.


## L1 composition and operation

`MemoryProjectionCache` takes an authorized `Arc<dyn ProjectionSource>`, one shared
`Arc<dyn MonotonicClock>`, a codec and explicit `MemoryCacheSettings`. The compiled
`read` example shows composition. The source normally uses existing PostgreSQL
inspection ports through `ProjectionRepositories`. Run calls within a Tokio timer
context. The implementation starts no background tasks and holds no cache mutex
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
ordinary reads or refresh rebuild the L1. Redis and a cached advisory wake adapter
are still pending; existing runtime/HTTP constructors continue using their
explicit supplied ports.
