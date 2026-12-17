# Concurrent retention workload comparison

This ignored PostgreSQL comparison runs the same configured synthetic workload
with maintenance disabled and enabled in separate fresh PostgreSQL 17 containers.
The suite refuses both `WDRR_TEST_DATABASE_URL` and
`WDRR_TEST_DISPOSABLE_CLUSTER_URL`. By default the two trials run
maintenance off then on, followed by on then off.
It exercises the real admission, cancellation, outbox dispatch and retention
adapters. It does not run provider workers or an external publication transport.

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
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
| WDRR_RETENTION_LOAD_ENTROPY | low | low, high, mixed |
| WDRR_RETENTION_LOAD_TRIALS | 2 | 1–20; mode order alternates each trial |
| WDRR_RETENTION_LOAD_PACE_MS | 0 | 0–1,000 between each producer's jobs |
| WDRR_RETENTION_LOAD_OBSERVE_SECONDS | 0 | 0–300 after cleanup; shorter than profile timeout |

A conservative content estimate, `(history + jobs + 5) * (2 * payload_bytes + 32)`,
must also fit within 64 MiB. These are bounded test inputs, not production policy,
TTL, throughput or SLO defaults. The synthetic retention window is one microsecond
and each concurrent maintenance pass is followed by a one-millisecond delay.
Database setup and migrations are outside the measured-profile timeout.
`low` repeats bytes, `high` uses a deterministic xorshift sequence, and `mixed`
alternates repeated and pseudorandom 64-byte blocks. Seeds are reproducible;
this generator is synthetic content, not cryptographic randomness. Inline job
content varies by job ID; event bodies use one reproducible seed. The same
inputs are reconstructed for admission retries in every mode and trial.

A larger reproducible profile is:

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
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
pool capped at two. A separate observer pool is capped at three. This deliberately includes client pool contention at higher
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
connection-pool acquisition, SQL and any database lock waits. Separate
`*_pool_acquisition` distributions collect actual SQLx acquisition events within
each operation's future. Acquisition includes queuing, connection creation and
validation; it is not a pure queue-wait measurement. A publication call can
acquire more than once, and idle publication polls also acquire connections,
so acquisition sample counts differ from successful-publication counts.
No query text or payload is captured; observers collect numeric events only.
The instrumentation is test-only (`log`/`tracing` are development dependencies).

`foreground_us` covers the concurrent task group through stopping its current
maintenance pass. Final sweeps and invariant verification are excluded.
`cluster_wal_workload_bytes` covers foreground plus final sweeps;
`cluster_wal_settling_bytes` covers the subsequent configured observation interval.
`cluster_wal_bytes` is their sum. Setup and verification are excluded. These are
cluster-wide LSN differences, so background activity and autovacuum can contribute.
`content_*_bytes` sum logical local payload/reference/body bytes; retained digests
and metadata are excluded. `relations_*_bytes` include scheduler tables, indexes,
TOAST and audit, not only live payloads. Scrubbing can reduce content while total
relation storage grows due to new jobs, audit, WAL/MVCC churn and retained metadata.
No VACUUM or filesystem erasure is performed or implied.

Entropy and pacing are configurable; references remain short. Do not extrapolate
storage density or CPU cost from one entropy mode to another. Trial order
alternates, but fresh containers still share host resources and caches. Repeated
trials reduce one ordering bias; they do not establish causal overhead or
statistical significance on an uncontrolled development host.

## Acceptance boundary

The test fails on correctness errors, unexpected publication outcomes, malformed
or oversized profile inputs, or measured-profile timeout. It imposes no inferred
production latency threshold. The small profile runs with the existing ignored
PostgreSQL suite; larger commands are opt-in. Capture repeat trials on controlled
resources with application-representative payloads and approved service levels
before claiming production readiness. Exact per-query database wait attribution, pure pool-queue time, production
vacuum capacity, sustained deployment churn, provider execution and deployment
restore/erasure drills remain outside this synthetic comparison.


## Original single-trial observations

These original captures predate configurable entropy and repeated trials.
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


## Separate contention observations

A dedicated pool samples PostgreSQL waits during foreground work and final
cleanup, sleeping at least five milliseconds between queries. It filters fixed
writer/maintenance application names in the fixture database and records only
aggregate numeric results. For each observed backend/wait-start episode it keeps
the largest sampled age from `pg_locks.waitstart`. Summed episode maxima are a
lower bound on observed backend lock-wait time, not exact total time or wall-clock
time. Short waits, completed tails and unsampled episodes are missed. Role totals
cannot be allocated to individual admission/cancellation statements. Zero samples
of waits do not prove absence of contention. The observer reports its own query
latency, the maximum waiting-lock rows across both roles, and truncation at
100,000 samples or distinct episodes. Sampling adds overhead in both modes.

`pool_acquisition_and_database_lock_waits_are_observed_separately` deliberately
holds a single pool connection, checks the second acquisition remains pending
without a database wait, then releases it and verifies an acquisition event.
It separately holds a capacity row lock, observes the waiting database statement,
releases the lock and verifies completion. This detects broken SQLx event
collection after dependency changes without relying on a latency threshold.

## Longer paced/settling run

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  WDRR_RETENTION_LOAD_ENTROPY=mixed \
  WDRR_RETENTION_LOAD_TRIALS=1 \
  WDRR_RETENTION_LOAD_JOBS=128 \
  WDRR_RETENTION_LOAD_HISTORY=1024 \
  WDRR_RETENTION_LOAD_PRODUCERS=4 \
  WDRR_RETENTION_LOAD_PAYLOAD_BYTES=4096 \
  WDRR_RETENTION_LOAD_BATCH=32 \
  WDRR_RETENTION_LOAD_PACE_MS=10 \
  WDRR_RETENTION_LOAD_OBSERVE_SECONDS=65 \
  WDRR_RETENTION_LOAD_TIMEOUT_SECONDS=180 \
  cargo test -p wdrr-scheduler-postgres --test retention_load_postgres \
  concurrent_retention_preserves_work_and_reports_off_on_comparison \
  -- --ignored --nocapture
```

The settling interval samples `pg_stat_user_tables` every five seconds after
cleanup. Live/dead tuple values are estimates; vacuum/autovacuum counters can lag.
No statistics reset, forced VACUUM or autovacuum policy changes are made. A
65-second interval gives a fresh default container a chance to run autovacuum;
it does not require that it runs or certify vacuum throughput. Relation-size
observations remain file allocations, not physical-erasure evidence. Increasing
pacing and job counts extends active concurrent writes; the settling period itself
is intentionally quiescent and does not model continuous production churn.

## Restart during concurrent writes

`maintenance_restart_converges_during_foreground_writes` uses a fixed small,
high-entropy fixture. An advisory-lock gate pauses the first maintenance pass at
its audit INSERT after the content UPDATE. Producers admit and cancel initial
jobs, and the real publisher acknowledges at least one delivery before the drill
interrupts that pass. Producers await restart before continuing subsequent jobs.
A row-lock probe waits for rollback, then checks that no scrub marker or retention
audit escaped. The gate is removed and a new maintenance adapter starts with
empty cursors while foreground work resumes. The same accounting, protected-state,
FIFO, idempotency and final-convergence checks must pass, without duplicate audit.

This is a dropped-future/task-restart drill using SQLx rollback cleanup. It does
not kill the OS process or simulate database failover. Previously returned commits
remain covered by once-only sweep/replay tests; the injected interruption targets
the first in-flight pass rather than every possible crash position.

```sh
cargo test -p wdrr-scheduler-postgres --test retention_load_postgres \
  maintenance_restart_converges_during_foreground_writes -- --ignored --nocapture
```


## Extended validation captures

The [repeated low-entropy capture](retention-v2-low-pg17.txt) and
[repeated high-entropy capture](retention-v2-high-pg17.txt) each contain two trials
with off/on then on/off order. They include actual acquisition distributions and
conservative lock-wait observations. The high profile uses 256 new jobs, 1,024
history jobs, four producers, 4,096-byte content and batch 32:

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  WDRR_RETENTION_LOAD_ENTROPY=high WDRR_RETENTION_LOAD_TRIALS=2 \
  WDRR_RETENTION_LOAD_JOBS=256 WDRR_RETENTION_LOAD_HISTORY=1024 \
  WDRR_RETENTION_LOAD_PRODUCERS=4 WDRR_RETENTION_LOAD_PAYLOAD_BYTES=4096 \
  WDRR_RETENTION_LOAD_BATCH=32 WDRR_RETENTION_LOAD_TIMEOUT_SECONDS=180 \
  cargo test -p wdrr-scheduler-postgres --test retention_load_postgres \
  concurrent_retention_preserves_work_and_reports_off_on_comparison \
  -- --ignored --nocapture
```

The [mixed-entropy settling capture](retention-v2-settling-pg17.txt) records only
profile metadata, table statistics and WAL/storage from the longer command above;
foreground latency and lock samples are intentionally omitted from that artifact.
The [restart capture](retention-v2-restart-pg17.txt) records the interrupted-pass
rollback and subsequent convergence. The [contention calibration](retention-v2-contention-pg17.txt)
records the deliberately blocked database statement; its accompanying test also
asserts the separate pool-acquisition path.

| Profile | Trials / modes | Scrubbed records per enabled run | Result |
| --- | --- | --- | --- |
| Low, 64 new / 128 history | 2 / 4 | 385 | All invariants passed |
| High, 256 new / 1,024 history | 2 / 4 | 2,561 | All invariants passed |
| Mixed, 128 new / 1,024 history, 65-second settling per mode | 1 / 2 | 2,305 | All invariants passed |
| Interrupted maintenance, 16 new / 16 history | 1 / 1 | 65 after restart | Rollback and final invariants passed |

In the longer PostgreSQL 17.11 run, autovacuum counters increased from 0 to 4
in both modes. Estimated dead tuples fell from 1,640 to 6 without maintenance
and from 3,904 to 50 with maintenance. The enabled run retained 16,400 bytes of
protected content after scrubbing and still allocated 8,617,984 scheduler relation
bytes. Those are lagging estimates and file allocations, not precise dead-row
counts, throughput targets, complete-vacuum certificates or erasure evidence.
The restart capture confirms two cancellations and one acknowledged publication
before interruption, zero escaped scrub/audit records from the aborted pass, and
successful convergence with fresh cursors.

These instrumented captures extend the earlier single-trial captures; differences
in content, observation overhead and trial conditions prevent treating the older
and newer numbers as one controlled regression series. Acquisition includes cold
connection creation/validation, and low-profile p99 values can be dominated by a
single first acquisition. Lock observations use statement-start timestamps so
observer query time after a waiter disappears is not added to the observed age.
No arithmetic subtraction of these distributions yields exact database CPU time.
