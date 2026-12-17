# PostgreSQL query-plan baseline

Run the fixture against a disposable PostgreSQL database:

```sh
psql -X -v ON_ERROR_STOP=1 -d wdrr_plan_test \
  -f crates/wdrr-scheduler-postgres/benchmarks/query_plans.sql
```

The script applies the three schema migrations, inserts synthetic rows, runs
`ANALYZE`, captures `EXPLAIN (ANALYZE, BUFFERS)` output, and rolls back. Use a
dedicated database: the migration DDL can interact with existing objects even
though the transaction rolls back. A nonzero `psql` exit status means the
capture failed.

Each profile has 10,000 queues in one partition. The sparse profile has 100
active queues spread evenly through its ring; the dense profile has 10,000.
Each active queue has one head job. The admission idempotency lookup, admission
queue lock, and inspection head join match implemented query shapes in
`src/admission.rs` and `src/inspection.rs`. The current-cursor and advance
lookups match the provisional preparation path in `src/dispatch/cursor.rs`. Recheck
copied query text when those source queries change.

On PostgreSQL 17.10 the bounded sparse and dense lookups all used
`scheduler_active_ring` with both cursor and turn-end index conditions, no
filtered rows and three to six shared hits. The sparse wrap used a backward
index-only scan for the tail and a forward scan for the first row (six hits
total). These observations cover the synthetic fixture only.

## Captured baseline

Captured on 2026-09-28 with PostgreSQL 18.4, local default configuration,
warm buffers, and one session. Values below are observations from this run,
not latency targets or a production workload profile.
The [original plan output](baseline-pg18.txt) preserves plan nodes, row counts,
and buffer statistics for review.

| Query | Sparse plan and buffers | Dense plan and buffers |
| --- | --- | --- |
| Admission job-ID lookup | `scheduler_jobs_pkey` index scan; 3 shared hits | Same; 3 shared hits |
| Admission queue `FOR UPDATE` | `LockRows` over `scheduler_user_queues_pkey` index scan; 5 shared hits | Same; 5 shared hits |
| Inspection queue head | Nested loop over queue primary key and job FIFO unique index; 7 shared hits | Same; 7 shared hits |
| Candidate next active ring row | Global `scheduler_user_queues_ring_position_key` index scan; 198 rows filtered, 11 shared hits | Same index; 1 row filtered, 3 shared hits |

The candidate ring query did not use `scheduler_active_ring` in this run. In
the sparse profile, the chosen global index visited inactive rows before it
found the next active row. The future claim implementation must measure its
actual bounded traversal query under sparse and dense sets and address this
choice if it scales with inactive queues. These plans do not measure admission
throughput, lock contention, cold I/O, churn, or the PostgreSQL 17 container
used by integration tests. Milestone 2's representative workload validation
remains open until the Milestone 0 load profile is defined.

## After partition-scoped ring uniqueness

The [2026-09-29 PostgreSQL 18.4 rerun](after-ring-index-pg18.txt) uses the
forward migration that replaces the global ring-position uniqueness index
with a partition-scoped unique index. Both implemented ring lookup shapes
used `scheduler_active_ring` in sparse and dense profiles with no filtered
rows. The current-cursor lookup recorded 6 shared hits in sparse mode and 3
in dense mode; both advance lookups recorded 3. These observations remain
synthetic and do not prove the future claim transaction's plan or workload
performance.

## Idle recovery and publication

Run [recovery_plans.sql](recovery_plans.sql) as above. With 1,000 future
pending jobs, 1,000 live handoffs, 1,000 live started leases and 3,000 live
delivery claims, PostgreSQL 17.10 used the expiry, handoff, lease and
outbox eligibility indexes respectively. Each scan put the statement-time
cutoff in its index condition and reported two shared buffer hits, zero
results and no rows removed by filtering.

## Partition expiry discovery

Run `partition_expiry_plans.sql` with the same disposable-database command
above, replacing the script filename. It applies the base schema and partition
expiry index inside a rolled-back transaction. Both profiles have 10,000 user
queues: sparse has 100 active jobs with one due; dense has 10,000 active jobs,
all due. Both partitions coexist so the query must filter by provider.
The query matches `PostgresExpiryRepository::expire_partition`, including the
stable database-time discovery cutoff and ten-candidate budget. The transaction
still rechecks each job using current database time after locking.

The [captured plans](partition-expiry-pg17.txt) were recorded on 2026-11-11
with PostgreSQL 17.11, default container settings, warm buffers, and one session.
The sparse lookup used `scheduler_jobs_partition_due`, with partition and time
conditions in the index condition, returning one row with three shared hits.
The dense lookup chose `scheduler_jobs_expiry` plus incremental sort, read
eleven rows to return ten, and recorded three shared hits with no rows removed
by its filter. The planner can choose a different index as data changes. These
synthetic observations do not establish production latency, bounded lock waits,
or behavior under skewed deadlines, churn, or contention.

## Job and delivery diagnostics

Run `diagnostic_plans.sql` with the disposable-database command above, replacing
the script filename. The rolled-back fixture applies the schema columns used by
the diagnostic queries, seeds the same sparse/dense queue profiles, and adds
one delivery per other job plus 1,000 versions for the dense target job. Copied
queries match the job point lookup and delivery-history page in `src/inspection.rs`.

The [captured plans](diagnostics-pg17.txt) were recorded on 2026-11-12 with
PostgreSQL 17.11, default container settings, warm buffers, and one session.
Both job lookups used `scheduler_jobs_pkey` and a queue-primary-key subplan for
the stored-head flag, with seven shared buffer hits each and no rows removed
by the head filter. The delivery page after version 500 used
`scheduler_outbox_job_id_transition_version_key`, returned ten rows without a
sort or filtered rows, and recorded seven shared hits. No new index was needed.
These synthetic observations do not establish production throughput, cold-I/O
behavior, or latency under concurrent writers and publishers.

## Global unpublished backlog diagnostics

Run `outbox_backlog_plans.sql` against a disposable database with the command
above, replacing the script filename. It extends the diagnostic fixture with
published and live-claim rows, leaving 10,599 unpublished deliveries. Fixture
setup uses an offset only to choose a late continuation key; adapter queries
use timestamp/ID keyset continuation.

The [captured plans](outbox-backlog-pg17.txt) were recorded on 2026-11-12 with
PostgreSQL 17.11, default container settings, warm buffers, and one session.
First and continuation pages used `scheduler_outbox_backlog`, returned ten rows,
and recorded three shared buffer hits each. Continuation appeared as a row-key
index condition without filtering an earlier prefix. The 100-delivery health
sample used `Aggregate -> WindowAgg -> Limit -> Index Scan`: 101 index rows
entered windowing and aggregation, with four shared hits. This confirms the
sample limit precedes aggregation in this fixture. No new index was added.
These synthetic observations do not establish production latency or physical
I/O bounds under dead tuples, churn, concurrent publication, or contention.

## Queue dispatch snapshots

Run `queue_dispatch_plans.sql` with the disposable-database command above,
replacing the script filename. It uses the queue profiles from the diagnostic
fixture, 10,102 shared-rate rows, and 1,000 terminal jobs before the target FIFO
head. The same point query runs with provider, tenant, and namespace rate scopes.

The point fixture also probes outstanding leases through
`scheduler_jobs_one_lease_per_fifo` with a lateral limit of one. A PostgreSQL
17 rerun used an index-only scan on that index for all three scopes. The
[earlier captured plans](queue-dispatch-pg17.txt) predate this extra check and were recorded on 2026-11-12 with
PostgreSQL 17.11, default container settings, warm buffers, and one session.
All three scopes used queue and rate primary-key index scans. The bounded
lateral head lookup used the full FIFO unique index condition, including
`user_sequence = q.head_sequence`, and returned one row despite the historical
prefix. Each query recorded fourteen shared buffer hits. PostgreSQL chose a
sequential scan of the two-row partition fixture, filtering one row. No index
was added. These synthetic plans do not establish production latency or behavior
under large partition populations, churn, or concurrent policy changes.

## Partition health and active-queue inspection

Run `partition_operations_plans.sql` against a disposable database with the
`psql` command above, replacing the filename. It applies the current migrations
inside a rolled-back transaction. Each synthetic partition has 10,000 queues:
sparse has 100 active queues and dense has 10,000. Both include held queues.
An additional 1,000 empty partitions exercise the health point-query access
path. One dense FIFO has 1,000 terminal jobs before its stored head. Copied
queries match `src/inspection/sql/partition_health.sql` and `active_queues.sql`;
recheck them when those embedded query bodies change.

The [filtered plans](inspection-filters-pg17.txt) were recorded on PostgreSQL
17.10 with three exact alias matches per profile. For a one-row page and
lookahead on the dense ring, missing and sparse filters used seven and
sixteen shared hits respectively, including the exact ID probe. Both custom
and generic plans used `scheduler_inspect_active_alias`. The unfiltered branch
was never executed on a filtered request. Provider pages used both provider
indexes. Unfiltered sparse, dense and deep continuation pages used the
inspection ring index with 60, 50 and 50 shared hits in this run. The FIFO
lock read one row through `scheduler_jobs_active_fifo` with five shared hits
despite the 1,000 preceding terminal jobs. The preparation queue lock used
`scheduler_queue_ring_position` and an index-only lookup on
`scheduler_jobs_one_lease_per_fifo` with nine shared hits overall. The
non-locking check for a leased FIFO read one active sequence through
`scheduler_jobs_active_fifo` in four shared hits. Locking a prospective head
through the same index took five shared hits.

The [earlier captured plans](partition-operations-pg17.txt) were recorded on 2026-11-13
with PostgreSQL 17.11, default container settings, warm buffers, and one session.
Health used the partition primary key with three shared hits in both profiles.
Active pages used `scheduler_inspect_active_queues`, including held queues,
and limited candidates to eleven before exact FIFO-head lookups through the
job unique index. Sparse and dense pages recorded 60 and 50 shared hits,
respectively; a dense continuation through the deep history recorded 51.
No inactive-row filter scan was observed. The scheduling index retains its
`NOT held` predicate and remains separate from this inspection index.

These observations establish the captured synthetic access paths, not production
latency, throughput, or bounded lock waits. Returned pages are statement snapshots;
active membership can change between calls, and their ring order grants no
claim authority or fair scheduling position.

## Scoped job and delivery inspection

Run `scoped_job_inspection_plans.sql` with the disposable-database command above.
It applies the current migrations in a rolled-back transaction and seeds 10,001
jobs plus 10,000 deliveries for the target job. Query bodies match embedded
`inspection/sql/job.sql` (with the adapter's scope predicate suffix) and
`scoped_job_deliveries.sql`; recheck both when these statements change.

The [captured plans](scoped-job-inspection-pg17.txt) were recorded on 2026-11-13
with PostgreSQL 17.11, default container settings, warm buffers, and one session.
The matching job point probe used its primary key and four shared buffer hits,
including a head check against the one-row queue fixture. Wrong-user probes used
the FIFO identity index and rejected the job without executing head/history reads.
A delivery continuation after version 9900 returned eleven candidates through
`(job_id, transition_version)` index bounds, then sorted that bounded page, with
six shared hits total. Empty known history returned one scope witness; missing
and wrong-scope jobs did not execute the outbox scan. No new index was required.
These synthetic plans do not establish production latency, throughput, or physical
I/O bounds under churn, large payloads, or concurrent publication.

## Bounded aggregate eligibility

Decision [0079](../../../docs/decisions/operations.md#decision-0079)
uses the existing inspection active-queue index to select at most budget plus
one queues before bounded FIFO-head and shared-rate lateral lookups. The
[PostgreSQL 17 capture](eligibility-plans-pg17.txt) records actual nodes, rows,
loops, and shared buffers for 10,000 registered queues, sparse (100 active) and
dense (10,000 active) profiles, with 10,000 terminal-history jobs. Budget 100
returns 100/101 SQL rows, respectively, and classifies at most 100. Both profiles
use `scheduler_inspect_active_queues` and full FIFO-key index probes under a
per-head limit. The current regression also requires an indexed lease probe
per sampled FIFO, including the lookahead. Rate lookups are bounded lateral
probes. No planner options
were overridden. The management PostgreSQL test reproduces these observations:

```sh
cargo test -p wdrr-scheduler-management --test eligibility_postgres sparse_dense_plans -- --ignored --nocapture
```

These single-session fixture observations verify access shape; they do not
establish production latency, cold-cache behavior, lock contention, or SLOs.

[Retention candidate plans](retention_plans.md) record deep timestamp/ID
continuation over synthetic terminal and published history with the generic
prepared-query planner. Reproduce through the dedicated retention integration
test; these bounded-query checks do not establish production maintenance SLOs.

[Concurrent retention workload comparison](retention_load.md) runs configurable
synthetic off/on profiles with real admission, cancellation, publication and
maintenance adapters. It checks state/history/idempotency safety and reports
operation latency, content, relation-size and WAL observations. It does not
establish representative production latency or vacuum/erasure acceptance.

The same retention harness now includes deterministic entropy profiles, repeated
alternating trials, a longer paced/settling capture, actual acquisition timing,
bounded database-wait observations and a restart-under-load drill. Its calibration
checks keep pool acquisition distinct from sampled SQL lock waits; see the load
notes for the remaining measurement and deployment limits.
