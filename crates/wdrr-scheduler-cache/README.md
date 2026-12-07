# Non-authoritative cache projections

This optional member currently provides exact projection keys, typed values,
repository-backed source composition and bounded provisional candidate views.
L1 storage, expiry, version-floor lookup, Redis, fallback and
rebuild are being implemented under [decision 0104](../../docs/0104-recoverable-cache-projections.md).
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
core itself remains dependency-free. No Redis, SQLx or runtime client is installed.


`ProjectionCodec` now encodes all seven value families in closed version-one
envelopes tied to `ProjectionIdentity`. Construct it with an explicit
`CacheEntryLimit` (1 byte to 1 MiB); bounds apply before decoding and during
serialization. Wide integers are decimal strings; timestamps are signed decimal
nanoseconds from Unix epoch, preserving negative and sub-microsecond values.
Unknown/duplicate fields, unsupported versions, wrong deployment/key/family and
invalid typed observations are refused with sanitized errors. Encoded values
contain no payload bodies, credentials, audit actors or mutation tokens.
The compiled public example shows the round trip. This is a codec, not a cache
backend, freshness proof or execution authority.
