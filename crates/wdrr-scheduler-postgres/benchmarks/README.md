# PostgreSQL query-plan baseline

Run the fixture against a disposable PostgreSQL database:

```sh
psql -X -v ON_ERROR_STOP=1 -d wdrr_plan_test \
  -f crates/wdrr-scheduler-postgres/benchmarks/query_plans.sql
```

The script applies the two schema migrations, inserts synthetic rows, runs
`ANALYZE`, captures `EXPLAIN (ANALYZE, BUFFERS)` output, and rolls back. Use a
dedicated database: the migration DDL can interact with existing objects even
though the transaction rolls back. A nonzero `psql` exit status means the
capture failed.

Each profile has 10,000 queues in one partition. The sparse profile has 100
active queues spread evenly through its ring; the dense profile has 10,000.
Each active queue has one head job. The admission idempotency lookup, admission
queue lock, and inspection head join match implemented query shapes in
`src/admission.rs` and `src/inspection.rs`. The ring lookup is only a candidate
for the planned claim engine. Recheck copied query text when those source
queries change.

## Captured baseline

Captured on 2026-09-28 with PostgreSQL 18.4, local default configuration,
warm buffers, and one session. Values below are observations from this run,
not latency targets or a production workload profile.
The [full plan output](baseline-pg18.txt) preserves plan nodes, row counts,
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
