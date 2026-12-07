# Recover optional cache projections

The optional cache member provides advisory L1 and opt-in Redis projections.
PostgreSQL retains every accepted job and all scheduling authority. Applications
own exact-target authorization, stale-view presentation, connection/TLS/secrets,
resource budgets and hosting. Existing management constructors remain uncached.
Cached policy versions and TTL cannot authorize a job, confirm exact counters,
prove a completed drain or replace fenced PostgreSQL traversal.

## Compose and bound

Use separate deployment namespaces for independent authoritative databases. A
namespace participates in every hashed identity alongside the family, exact scope,
cursor and budget. Hashing does not encrypt cached values or grant read access.
Use the compiled `with_redis_store` example in the cache crate; every capacity,
entry byte bound, TTL and timeout is explicit. Capacity times the entry limit
bounds serialized resident bodies, with metadata and transient source/codec
allocations in addition. There are no production sizing or replication-lag defaults.

Redis needs EVAL plus PTTL/STRLEN/GET for the fixed exact-key read script, SET for
atomic PX writes and DEL for exact removal, within the application's configured
identity prefix. Connection handshake/authentication may need additional client
permissions selected by redis-rs and the application. A script/ACL denial becomes
a cache miss and source fallback, not a scheduler permission or durable mutation.
Select TLS features in the application and do not log client URLs or credentials.

Read budgets include waiting for the one serialized connection and lazy creation.
Failures/timeouts discard the local in-flight handle; later operations reconnect.
No reconnect/rebuild polling loop is installed. Total cache-miss latency can
include the Redis read budget, source budget and Redis write budget; applications
must account for them in their caller budget. Source timeouts are cooperative.

## Loss or outage

Inspect normal PostgreSQL-backed health/eligibility and source errors first. A
source observation has `Source` provenance and no cache TTL; Redis/L1 hits expose
positive remaining residency. Source errors are not converted into empty results.
A functioning cache may return stale observations while PostgreSQL is unavailable;
this provides no execution or database-health proof.

Leave durable jobs, queues, counters, rate slots and leases untouched. A Redis
outage can increase inspection traffic and latency. The controller falls back to
its source and valid values still succeed when cache writes fail. Existing L1
values can remain until their own expiry; source-created L1/Redis entries have
independent TTLs. Redis-derived L1 promotion cannot extend Redis expiry or L1 TTL.
No representative throughput or degraded-mode capacity guarantee is established.

For local L1 loss, ordinary misses reload source and may repopulate Redis. For
Redis loss, L1 may still serve advisory values; later misses or explicit refresh
rebuild the missing exact entries. `clear` invalidates only this process's L1 and
prior L1 fills. It does not flush Redis. Do not use global key enumeration or
FLUSHDB as an application recovery step.

## Refresh or known policy change

Authorize the exact requests, then call `refresh` with an explicit list and
`ProjectionBatchLimit` (1–1000). It bypasses both read layers and reads sequentially.
An oversized list fails before source access. Reported attempted includes a failed
request; earlier cache-only writes survive. Stored counts one result if either
layer accepted it. Missing source rows remove only exact entries; failures do not
invent absence. Oversized valid values count as uncached source success.

If a caller has observed a durable policy version, use `with_minimum_version`
for that policy key. Old cache entries miss; old source versions return an error.
Health/queue/wake snapshots have no single version floor, and policy-version
matches cannot prove live counters. Refresh and concurrent publication are not
atomic or monotonically current. Exact Redis removal is available through
`RedisProjectionStore::remove`; writers racing removal may repopulate it.

## Upgrade and validation

The closed version-one codec and hashed identities are part of the adapter
contract. Unsupported/wrong-identity/corrupt/nonexpiring/oversized entries miss and
reload source. For independent data or incompatible future envelope changes,
choose an explicit new namespace and let old entries expire. No scheduler schema
migration or durable restore depends on Redis contents. Do not treat cache
maintenance as payload retention or erase durable audit/history.

Run the cache crate's documented default/Redis checks against disposable fixtures.
Current functional evidence covers real expiry, loss, corruption, reconnect,
PostgreSQL source fallback/rebuild, and stale cached advice versus normal
fenced FIFO/hold/start checks under decision 0104. Representative load validation is
deferred under decision 0094 and must be completed with the application's profile.


## Opt into wake advice

Compose `CachedPartitionWakeRepository` over the application-owned cache, then
supply it to `PartitionWakeHints` and the runner/pool's `run_with_wake_hints` entry
point. Existing polling entry points stay unchanged. Authorize/configure the
partition and exact read budget before composition. The wrapper's `observation`
method exposes provenance; the core advisory interface intentionally returns
only the original wake snapshot. It grants no claim/start permission.

Keep explicit hint read timeout, minimum yield and normal idle delay. The runtime
includes hint-read time in the original poll deadline and never extends that
deadline, even if a cached opportunity is far in the future or Redis/source stalls.
Cached timestamps are not advanced by a process clock; they describe their
original database observation and can be stale. Missing/incomplete/error advice
retains polling. Normal PostgreSQL dispatch rechecks every gate. Do not interpret
cached complete advice as continuously eligible work or an instruction to skip
new authoritative scans. Existing shutdown cancellation/draining rules apply.
