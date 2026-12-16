# Bounded concurrent producer and worker workload

The ignored `dispatch_load_postgres` suite runs finite synthetic demand against
fresh PostgreSQL 17 containers. The suite refuses both `WDRR_TEST_DATABASE_URL`
and `WDRR_TEST_DISPOSABLE_CLUSTER_URL`. Each sparse/dense profile in each trial
gets a separate server. No production worker-pool API is introduced. The Tokio
current-thread test
runtime drives concurrent asynchronous tasks; this does not benchmark CPU-parallel
handler execution.

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  cargo test -p wdrr-scheduler-runtime --test dispatch_load_postgres \
  -- --include-ignored --nocapture --test-threads=1
```

| Variable suffix (prefix `WDRR_DISPATCH_LOAD_`) | Default | Range |
| --- | --- | --- |
| REGISTERED | 128 | 32–2,048 |
| TRIALS | 2 | 1–4 |
| JOBS_PER_PRODUCER | 128 | 8–512 |
| PRODUCERS | 2 | 1–4 |
| WORKERS | 4 | 2–8 |
| POOL | 4 | 1–8 |
| HANDLER_MS | 25 | 1–100 |
| PACE_MS | 1 | 0–100 |
| TIMEOUT_SECONDS | 120 | 1–600 per profile, including setup/checks |

Trial zero runs sparse then dense; trial one runs dense then sparse, and
subsequent trials alternate likewise. Both trial and position are zero-based.
At most eight profiles run per invocation, each with its own timeout and sample
caps. No distributions are pooled across trials. `TRIALS=1` reproduces the former
single-trial workload schedule.

Each database has REGISTERED queues (128 by default). The minimum of 32 fits
the maximum supported active subset (four producers times eight users). Setup admits and successfully completes
one job per user through normal durable ports, leaving empty queues with weights
cycling 1–3. Setup is outside workload measurements. Sparse demand uses one user
per producer; dense demand uses eight. Each producer owns its FIFOs, so job IDs,
payload ordinals and per-user order are deterministic despite cross-user arrival
variation. Costs cycle 1–4. Total new jobs are producers times jobs per producer.

Producers start together and each waits after its first admission until a real
handler enters. This startup handshake ensures producer/worker overlap; later
admissions run with configured pacing and a fixed window of eight outstanding
jobs per producer. A successful worker completion returns one window permit,
keeping admission and execution interleaved rather than front-loading the entire
job population. Window waits are excluded from admission-call latency. One dispatch lane uses scan
budget four; at most WORKERS ClaimWorker futures run concurrently. Claims are
issued only with an available local worker slot. Synthetic handlers delay for
HANDLER_MS and return success; provider/user spacing is one microsecond. No
provider network, retry/recovery or publisher is measured. Events remain pending.
`handler_entries_during_production` counts entries while any producer task is
unfinished, including its pacing/window waits; it does not count simultaneous
admission transactions. Worker timing is handler 30 seconds, initial lease 60 seconds, maximum lease
120 seconds and handoff five seconds, independently of the whole-profile guard.

Every handler verifies its expected per-user ordinal, first attempt, and absence
of another active handler for that user. A separate observer pool (one connection)
samples committed queue heads/counts, partition pending/lease/unstarted counts,
global pending count and capacity in one statement while writers run. The final
check verifies every workload job ID, payload, user and durable sequence, all
terminal jobs/outbox intents, drained counters and reset credit. Observer samples bracket the workload and can include startup/final states.
The observer reads all fixture rows, bounded by 2,048 setup jobs plus at most
2,048 new jobs;
it is test instrumentation rather than a proposed production diagnostic query.
Timeout/error drops JoinSets, aborting outstanding task futures. Containers own
all durable state for cleanup. Dispatch and observer samples each cap at 100,000;
exceeding a cap fails instead of reporting a partial successful run.

## Measurements and limits

Each operation reports nearest-rank p50/p95/p99/max microseconds. Admission timing
covers only the adapter call. Dispatch timing includes coordinator/preparation/
claim and reports all outcomes, including continuations and unavailable polls.
Worker execution covers start, configured handler delay and terminal completion;
it excludes preceding dispatch and includes runtime scheduling overhead. Times
include client pool acquisition, SQL and lock waits, without per-query attribution.
`setup_us` includes container startup, migration, provisioning, seed admission/
completion and the first inactive-row snapshot, ending before writer/observer
pool construction. It is separate from workload and final verification time.
The workload interval starts before releasing the producer barrier and ends after
all producers and workers return; observer shutdown and final verification follow.
The observer's own query duration is reported separately. Its concurrent work
adds database overhead and can affect measured writer latency.

Sampled client pool occupancy uses SQLx size/idle observations (separate reads,
not an atomic snapshot). `pool_max_busy` and `pool_zero_idle_samples` describe
observed occupancy, not queued callers, acquisition latency or server utilization.
Lock observations select only `dispatch_load_writer` sessions in the current
database, recording sampled waiting lock rows, maximum waiters and maximum
observed wait age from `pg_locks.waitstart`. The two lock subqueries are separate
observations even within one statement. Ages are lower bounds on observed waits;
short waits can be missed, rows can repeat across samples, and row sums are not
unique wait counts or total wait time. Sampling sleeps five milliseconds after
each query, so its effective period also includes query time. Zero observations
do not establish absence of contention. A separate held-capacity-lock calibration
verifies a busy single-connection writer pool and an actual waiting lock, without
changing scheduler state.

These profiles are finite arrivals followed by draining, not a fixed-duration
steady state. Sparse runs intentionally limit eligible parallelism below worker
capacity; compare inputs and sample counts before interpreting latency. Captures
include legacy single trials in sparse-then-dense order and newer repeated
trials with alternating order, all on a shared development host. Repetition
reduces fixed-order bias but is not a statistical or production SLO claim. No
exact oracle trace is asserted while eligibility changes. Numeric fairness bounds, provider slot utilization, I/O,
autovacuum, representative populations, deployment failover and approved SLOs
remain separate acceptance work.

A larger profile is:

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  WDRR_DISPATCH_LOAD_TRIALS=1 \
  WDRR_DISPATCH_LOAD_JOBS_PER_PRODUCER=512 \
  WDRR_DISPATCH_LOAD_PRODUCERS=4 \
  WDRR_DISPATCH_LOAD_WORKERS=8 \
  WDRR_DISPATCH_LOAD_POOL=4 \
  WDRR_DISPATCH_LOAD_HANDLER_MS=50 \
  WDRR_DISPATCH_LOAD_TIMEOUT_SECONDS=180 \
  cargo test -p wdrr-scheduler-runtime --test dispatch_load_postgres \
  bounded_producers -- --ignored --nocapture
```

Legacy single-trial captures: [default suite](dispatch-load-default-pg17.txt),
[larger workload](dispatch-load-larger-pg17.txt).

The PostgreSQL 17.11 captures completed 256 jobs per default profile and 2,048
per larger profile, with no invariant failures. Default sparse/dense runs reached
two/four overlapping handlers; larger sparse/dense runs reached four/six. Across
all four measured profiles, 4,608 workload jobs completed and 15,411 committed
state samples passed. These counts exclude 128 setup jobs per database. Captures
retain numeric observations and test summaries, omitting local compiler paths.

## Repeated baseline and constrained configurations

The default command above now runs two trials (four fresh databases). Every
workload, distribution and sampled-state line includes `trial`, `position` and
`profile`; calibration is a separate observation outside the profile trials.
Settings remain constant across the two trials. Compare each trial's sample
counts and quantiles separately; averaging p95 values does not yield an aggregate
p95. Database setup is repeated each time and remains outside workload timing.

A second configuration keeps identical job counts, arrival pacing, weights and
costs, but reduces the pool to one connection and worker slots to two, with a
50-millisecond handler delay:

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  WDRR_DISPATCH_LOAD_TRIALS=2 \
  WDRR_DISPATCH_LOAD_POOL=1 \
  WDRR_DISPATCH_LOAD_WORKERS=2 \
  WDRR_DISPATCH_LOAD_HANDLER_MS=50 \
  cargo test -p wdrr-scheduler-runtime --test dispatch_load_postgres \
  bounded_producers -- --ignored --nocapture
```

Repeated captures: [baseline suite](dispatch-load-repeated-default-pg17.txt),
[constrained configuration](dispatch-load-repeated-constrained-pg17.txt).
These configurations change pool, worker and handler settings together; their
comparison cannot isolate the causal effect of any one setting. Configuration
runs are sequential (baseline then constrained), without randomized ordering,
confidence intervals or claims of deployment capacity. Longer populations,
steady-state demand, isolated parameter sweeps and failover remain separate work.

The repeated PostgreSQL 17.11 captures completed 1,024 jobs per configuration
across four fresh databases each, with 10,097 invariant samples in total and no
failures. Both captures retain all six numeric lines per profile (workload,
sampled state and four operation distributions) with the verified order
`0/0/sparse`, `0/1/dense`, `1/0/dense`, `1/1/sparse`. The baseline full suite also
passed the input/schedule checks and held-lock calibration; the constrained run
executes the repeated workload only. Individual samples remain available in the
captures without an aggregate performance conclusion.

## Registered population with fixed active demand

The registered-population comparison repeats the default workload at 128 and
1,024 queues. Producers, job counts, active-user mapping, weights, costs, pacing,
worker/pool limits and handler delays stay identical. All numeric profile lines
now include `registered`, and each workload line reports `setup_us` and
`inactive_queues_checked`. The fixture compares complete JSON row snapshots of
all inactive queues before and after each workload. The expected inactive count
is REGISTERED minus the active subset. Workload jobs must still start at durable
sequence two, following exactly one terminal seed job per registered user.

Run the default command for the 128-queue capture, then:

```sh
env -u WDRR_TEST_DATABASE_URL -u WDRR_TEST_DISPOSABLE_CLUSTER_URL \
  WDRR_DISPATCH_LOAD_REGISTERED=1024 \
  WDRR_DISPATCH_LOAD_TRIALS=2 \
  WDRR_DISPATCH_LOAD_TIMEOUT_SECONDS=180 \
  cargo test -p wdrr-scheduler-runtime --test dispatch_load_postgres \
  bounded_producers -- --ignored --nocapture
```

Captures: [128 queues](dispatch-load-population-128-pg17.txt),
[1,024 queues](dispatch-load-population-1024-pg17.txt).
Each capture has two alternating-order trials and four fresh databases. The
active subsets remain two users for sparse and sixteen for dense demand, with
256 workload jobs per database. The population configurations run sequentially,
128 first; their ordering is not randomized or alternated across configurations.

Setup scales with registered queues because it uses normal durable transitions.
The larger population also retains more terminal seed history. The observer
reads the entire fixture and therefore does more work per sample as population
grows; its sample count and query duration must accompany latency comparisons.
Snapshots are outside workload timing. These comparisons validate finite workload
correctness and untouched inactive metadata; they do not isolate ring-index
lookup cost from observer, history, cache or planner effects, prove asymptotic
traversal bounds, or establish deployment-scale performance/SLOs.

The population captures completed 2,048 workload jobs across eight fresh profiles
on PostgreSQL 17.11. All 5,677 sampled invariant checks passed, and all 4,536
inactive queue row comparisons matched their pre-workload snapshots. The full
128-queue suite passed four checks; the 1,024-queue command passed its repeated
workload check. Captures retain unchanged workload settings and verified profile
order, without combining trial percentiles or attributing latency differences
to the ring index alone.
