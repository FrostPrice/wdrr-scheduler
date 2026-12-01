# Concurrent retention workload comparison

This ignored PostgreSQL test runs the same configured synthetic workload twice,
with maintenance disabled and enabled, in separate fresh PostgreSQL 17 containers.
It exercises the real admission, cancellation, outbox dispatch and retention
adapters. It does not run provider workers or an external publication transport.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-postgres --test retention_load_postgres \
  -- --ignored --nocapture
```

Existing databases are explicitly refused: this comparison needs independent
fresh databases and never deletes application tables to reset them. Docker must
be available. The fixture's default container lifecycle removes each database.

## Profile inputs

| Environment variable | Small fixture default | Accepted range |
| --- | --- | --- |
| WDRR_RETENTION_LOAD_JOBS | 64 | 1–10,000 |
| WDRR_RETENTION_LOAD_HISTORY | 128 | 1–10,000 |
| WDRR_RETENTION_LOAD_PRODUCERS | 2 | 1–16, at most new-job count |
| WDRR_RETENTION_LOAD_PAYLOAD_BYTES | 1,024 | 1–65,536 |
| WDRR_RETENTION_LOAD_BATCH | 8 | 1–100 |
| WDRR_RETENTION_LOAD_TIMEOUT_SECONDS | 120 | 1–3,600 per measured profile |

A conservative content estimate, `(history + jobs + 5) * (2 * payload_bytes + 32)`,
must also fit within 64 MiB. These are bounded test inputs, not production policy,
TTL, throughput or SLO defaults. The synthetic retention window is one microsecond
and each concurrent maintenance pass is followed by a one-millisecond delay.
Database setup and migrations are outside the measured-profile timeout.

A larger reproducible profile is:

```sh
env -u WDRR_TEST_DATABASE_URL \
  WDRR_RETENTION_LOAD_JOBS=512 \
  WDRR_RETENTION_LOAD_HISTORY=2048 \
  WDRR_RETENTION_LOAD_PRODUCERS=4 \
  WDRR_RETENTION_LOAD_PAYLOAD_BYTES=4096 \
  WDRR_RETENTION_LOAD_BATCH=32 \
  WDRR_RETENTION_LOAD_TIMEOUT_SECONDS=180 \
  cargo test -p wdrr-scheduler-postgres --test retention_load_postgres \
  -- --ignored --nocapture
```

## Workload and checks

History is seeded outside measurement using synthetic expired terminal rows and
published events with old anchors. Foreground producers each use a user FIFO and
alternate inline payloads and references across job IDs. They admit, cancel and
immediately retry identical admission while a publisher and, in the enabled
profile, a maintenance lane run concurrently. A barrier coordinates their start.
The writer/publisher pool has at most four connections; maintenance has its own
pool capped at two. This deliberately includes client pool contention at higher
producer counts. No ordinary job or event content is directly deleted by setup
or verification.

Protected fixtures include pending and future-retry jobs, an unstarted lease,
an unpublished delivery with a live claim, and a published delivery with a live
claim. Complete protected job/delivery records, partition/capacity state, earned
credit, queue metadata and shared/provider rate slots must match their initial
snapshots once foreground work has settled.
After foreground work, an independent bounded final sweep converges remaining
eligible content. Its latency and counts are reported separately from concurrent
passes. Verification then checks every new job's matching admission, conflicting
immutable input, original cancellation delivery/version, FIFO sequence allocation,
exact active counters/heads, retained job/delivery history and once-only audit.
Repeats must add no audit or quota/sequence growth. Removed-byte reports must
match the independently queried change in stored content bytes.

## Reading output

Each `retention_load` line is a bounded numeric observation labeled by enabled
state and phase. Operation samples report nearest-rank p50/p95/p99 and maximum
microseconds. Admission retries have their own distribution. Cancellation samples
include constructing the synthetic event and repository work. Publication samples
cover successful claim/publish/ack calls through an in-process validating
publisher; idle polling is excluded from those samples. Maintenance distributions
include no-op/skipped passes. End-to-end operation times include client work,
connection-pool waits, SQL and any database lock waits; they do not isolate each
source of latency.

`foreground_us` covers the concurrent task group through stopping its current
maintenance pass. Final sweeps and invariant verification are excluded.
`cluster_wal_bytes` covers foreground plus final sweeps, excluding setup and
verification. It is a cluster-wide LSN difference, so background WAL can contribute.
`content_*_bytes` sum logical local payload/reference/body bytes; retained digests
and metadata are excluded. `relations_*_bytes` include scheduler tables, indexes,
TOAST and audit, not only live payloads. Scrubbing can reduce content while total
relation storage grows due to new jobs, audit, WAL/MVCC churn and retained metadata.
No VACUUM or filesystem erasure is performed or implied.

Payloads and bodies intentionally use repeated synthetic bytes and are highly
compressible; references are short. Do not extrapolate storage density or CPU cost
to different payload entropy. The off profile runs before the on profile; trials
use fresh containers but share host resources and caches. Single-trial latency
comparisons do not establish causal overhead or statistical significance.

## Acceptance boundary

The test fails on correctness errors, unexpected publication outcomes, malformed
or oversized profile inputs, or measured-profile timeout. It imposes no inferred
production latency threshold. The small profile runs with the existing ignored
PostgreSQL suite; larger commands are opt-in. Capture repeat trials on controlled
resources with application-representative payloads and approved service levels
before claiming production readiness. Direct lock-wait/pool-wait attribution,
autovacuum behavior, long-running churn, provider execution and deployment
restore/erasure drills remain outside this synthetic comparison.


## Captured synthetic observations

The [small capture](retention-load-small-pg17.txt) and
[larger capture](retention-load-large-pg17.txt) use PostgreSQL 17.11, default
container configuration, a shared development host, and one fixed-order off/on
trial per profile. These captures contain only synthetic numeric observations.

| Observation | Small off | Small on | Larger off | Larger on |
| --- | --- | --- | --- | --- |
| Admission p99, microseconds | 48,795 | 48,541 | 61,990 | 30,212 |
| Admission retry p99, microseconds | 643 | 881 | 14,352 | 6,149 |
| Cancellation p99, microseconds | 14,391 | 20,986 | 45,834 | 26,792 |
| Successful publication p99, microseconds | 9,399 | 4,451 | 24,156 | 13,653 |
| Concurrent maintenance passes | 0 | 37 | 0 | 100 |
| Concurrent maintenance p99, microseconds | — | 55,814 | — | 48,265 |
| Total scrubbed records, including final sweep | 0 | 385 | 0 | 5,121 |
| Removed logical content bytes | 0 | 361,755 | 0 | 19,929,545 |
| Final logical content bytes | 365,867 | 4,112 | 19,945,945 | 16,400 |
| Cluster WAL bytes, foreground plus final sweep | 379,616 | 714,648 | 2,459,112 | 7,009,704 |
| Final scheduler relation bytes | 1,531,904 | 1,679,360 | 3,940,352 | 6,144,000 |

Both modes passed every state, history and idempotency invariant. Enabled runs
also reconciled every returned scrub count with an audit and every removed-byte
count with the content difference. The only remaining content was intentionally
protected. Latency varies in both directions between modes; the table does not
establish that retention improves or degrades production latency. Increased WAL
and relation size in enabled runs illustrate why logical scrubbing must be
budgeted alongside audit growth and MVCC/vacuum work, even when content shrinks.
