# Recover workers, coordinators, and hosting

## Coordinator failover

1. Inspect partition health, including coordinator owner, fence, lease status,
   and observation time. A live row does not prove the process is healthy; an
   expired row does not authorize the reader to dispatch.
2. Check the application's coordinator runner and PostgreSQL connectivity. Allow
   a healthy replica to acquire the database lease through the normal adapter.
   A takeover increments the fence and rejects the former owner's stale claims.
3. Inspect health and queue progress again. Do not replace lease rows or manually
   advance fences. Kubernetes ownership and Redis hints do not replace the
   PostgreSQL fence.

<a id="duplicate-fifo-leases-before-upgrade"></a>
## Leased FIFO checks before upgrade

A FIFO can have a single lease on a stored head that skips earlier active
work. Older schemas can also contain multiple leases after a head repair.
Take a backup and schedule a maintenance window for the lease scan, any
backfill and the unique index build. Keep claim writers stopped throughout.

1. Stop admission, coordination, dispatch, new attempt starts and automatic
   restarts on every replica. Partition drain mode still permits dispatch.
   Allow in-flight calls to settle and workers to record known outcomes with
   their original tokens. Never guess a result for an uncertain call.
2. Run the [preflight SQL](../../crates/wdrr-scheduler-postgres/src/fifo_lease_preflight.sql)
   with `psql -X -v ON_ERROR_STOP=1 -f` and the file path, or call
   `migrate_postgres` with the migration role. The latter proceeds directly
   to migrations if the check passes. It holds the SQLx migration lock for
   both steps. If running SQL manually, exclude concurrent migration runs.
   Check `SHOW search_path` and `SELECT current_schema()` with the migration
   role. Set the path explicitly to the intended installation. If a table or
   the SQLx ledger resolves outside that schema, investigate missing objects
   and temporary tables before proceeding. Do not use a second installation
   to supply missing tables.
   If a table is missing after its creating migration succeeded, investigate
   and restore it from a verified backup. This also applies to missing
   `scheduler_jobs` after any successful migration. Never reset the ledger
   to recreate empty tables. Check that the relations are permanent tables.
   Restore a missing reporting state row from verified state, including its
   source, destination and frozen backfill progress. If a reporting or terminal-time trigger
   is missing or disabled, restore its definition and review affected audit
   rows and terminal jobs for missing deliveries or timestamps before resuming.
   The reporting backfill only covers gaps within its frozen boundary.

   If a timestamp range check is missing or incompatible, verify the affected
   columns and stored timestamps before replaying the
   [operational timestamp bounds](../../crates/wdrr-scheduler-postgres/migrations/README.md#operational-timestamp-bounds).

   The check compares the first two active rows with the stored head and
   count even on an indexed database. A lease beyond both rows requires
   a count of at least three. Each known sequence must be below
   `next_sequence`. The count cannot exceed one plus the number of
   allocated positions at or after the second active job. This bounded
   check cannot detect every counter mismatch.
   A refusal preserves the leases and reservations. Expired tokens count until
   released.

   If the check reports an incompatible `scheduler_jobs_one_lease_per_fifo`,
   keep writers stopped. Inspect its table, validity, key definitions and
   predicate. Have the database owner resolve the name conflict after
   reviewing dependencies. Rerun the check to identify any queue drift or
   duplicate leases before building the index. If SQLx already recorded
   migration `20261216182700` but its index is missing, replay the
   [index DDL](../../crates/wdrr-scheduler-postgres/migrations/20261216182700_enforce_one_lease_per_fifo.sql)
   once the preflight reports only the missing index. Recheck the catalog
   with the preflight. SQLx skips previously recorded migrations.

   If preflight reports a missing or incompatible handoff definition,
   keep writers stopped. Have the database owner review dependencies and
   restore the validated `scheduler_jobs_displaced_handoff_check` and the
   non-null boolean `handoff_displaced` column with default `false`. Preserve
   existing markers. If the column or its data was lost, recover it from
   a verified backup before proceeding. For a conflicting constraint
   before installation, resolve the name conflict first. Rerun preflight.
3. For a leased FIFO requiring repair or drain, keep writers stopped. On
   a database immediately before or after the unique index migration
   `20261216182700`, apply the
   [handoff marker](../../crates/wdrr-scheduler-postgres/migrations/20261216202653_record_displaced_handoffs.sql)
   and [verified backfill](../../crates/wdrr-scheduler-postgres/migrations/20261217130415_verify_and_backfill_displaced_handoffs.sql)
   together before running updated repair or recovery code. Run both even
   if the constraint already exists. From the repository root with the
   migration role and the target database selected, run

   ```sh
   psql -X -v ON_ERROR_STOP=1 --single-transaction \
     -f crates/wdrr-scheduler-postgres/migrations/20261216202653_record_displaced_handoffs.sql \
     -f crates/wdrr-scheduler-postgres/migrations/20261217130415_verify_and_backfill_displaced_handoffs.sql
   ```

   This step preserves tokens, reservations and SQLx history. It marks
   unstarted leases behind earlier active jobs and uses repair audit records
   since claim to identify handoffs that have returned to the head.
4. Use the updated library's repositories directly before startup migration.
   Enumerate the distinct `(namespace, tenant, provider, effective_user)` keys
   of leased jobs in bounded pages. For each key, [check and repair the queue
   head and counters](reconcile-and-delivery.md) under the normal writer locks.
   Use `PostgresQueueRepairRepository` with a complete, bounded recount. Stop
   on incomplete or over-limit repairs. Rerun the standalone preflight SQL.
   Resolve any remaining head or count mismatch before recovery. A duplicate
   lease refusal at this point requires the fenced drain below.
5. Run bounded `RecoveryRunner::recover_once` passes with the application's
   retry policy and terminal events. The reapers check each token and start
   marker, decline expired handoffs, and handle expired started attempts
   through retry or terminal transitions. Allow live leases to reach their
   deadlines. A zero-work pass alone cannot certify that all leases drained.
6. Confirm that `SELECT count(*) FROM scheduler_jobs WHERE state = 'leased'`
   returns zero after the drain, verify queue and capacity counters, then
   repeat step 2 to handle any missing index, then run `migrate_postgres`.
   SQLx builds the unique index for pending migrations and safely replays
   and records pending handoff migrations. Check that the unique partial index
   `scheduler_jobs_one_lease_per_fifo` is valid before restarting updated
   replicas. If recovery or reconciliation fails, keep dispatch stopped and
   investigate. Never clear tokens, edit migration history, or replay provider
   calls to make the index build succeed.

## Stuck or expired job leases

Run the recovery loop independently of dispatch. Under
[0118](../decisions/runtime.md#decision-0118), a worker write that returns
`Unavailable` pauses that lane for the configured retry delay. Dispatch
resumes with a fresh token. The original write may already have committed.
If the opt-in tracing warning repeats, check PostgreSQL connectivity, storage
errors, recovery progress and lease age. The application decides whether
to stop accepting HTTP requests.

1. Obtain exact-job inspection permission and inspect lifecycle/lease metadata.
   Distinguish unstarted handoffs from attempts with a committed start marker.
2. For an unstarted expired handoff, keep the bounded recovery runner active.
   Recovery releases reservations and refunds bounded credit once. A stale worker
   cannot start after recovery has fenced it out.
3. For started work, the application must continue its bounded lifecycle recovery
   runner. The runner handles expired deadlines, requested cancellations,
   exhausted attempts, retryable expired attempts, and insufficient retry windows
   using application-supplied terminal events and retry policy.
4. A live worker may complete or renew only through its current token. An outer handler timeout
   provides no reported result; leave the started lease for safe recovery.
   Application-caught provider timeouts instead return an application-chosen
   generic outcome and use the normal fenced transition path.
   Retries remain at least once, with provider/application idempotency where
   available. A confirmed successful result keeps success precedence over a
   racing cancellation request.
5. Reinspect job state, partition counters, and queue dispatch after a durable
   transition. If counters disagree, use the separate bounded checks and audited
   repair workflow. Diagnostic reads themselves release no reservation.

A cancellation command requires exact `CancelJob` permission and an enabled
lifecycle router. It terminalizes unleased/unstarted work or requests cancellation
of a started lease. Expiry requires separate `ExpireJob` permission and refuses
leased or not-yet-due work. A retry-wake command changes readiness only: inspect
its lifecycle version, then submit that version and a reason under `WakeRetry`.
It does not release a lease, replay terminal work, bypass a hold/pause, or create
an attempt. There is no bulk replay or raw lease-reset HTTP operation.

## Graceful termination

Application hosting owns signal handling and the runtime stop future. Wire and
verify this sequence with the application's selected runner configuration:

1. Stop admission to the terminating instance as appropriate for hosting, and
   stop requesting new claims in its dispatch runner. Other replicas may continue.
2. Signal the sequential partition runner. If shutdown is observed after a claim
   returns but before execution, the runner declines that unstarted claim. A
   decline failure leaves the durable lease for bounded recovery.
3. Allow an already started handler to finish within its configured request and
   completion budgets. If the process must exit, preserve lease-safe recovery;
   do not record guessed success/failure or delete leases.
4. Stop local recovery/outbox loops through their configured stop futures after
   allowing bounded in-progress operations. Keep healthy replicas running those
   loops, or arrange application startup to resume them.
5. Set the hosting termination grace period to cover configured handler timeout
   and completion margin. The library does not install Kubernetes resources,
   signal handlers, or a universal shutdown endpoint.

## PostgreSQL outage and backup restore

The application/platform owns backups, database failover, restore tooling, and
credential rotation. No restore API or automated disaster-recovery procedure is
implemented by the scheduler.

1. During outage, stop starting new work when authoritative PostgreSQL checks are
   unavailable. Redis/L1 state cannot authorize fallback execution. Application
   external calls already started may have uncertain results.
2. Restore into an isolated database and isolate former writers and publishers
   before switching applications. Restoring older state may lose completion and
   publication records while external effects remain real; database fencing
   alone cannot fence an older, separate database still accepting writers.
3. Reconcile the restored point with application/provider records and establish
   the recovery point's expected data loss and external-execution uncertainty.
   The library does not promise exactly once execution or exactly once delivery.
4. Run bounded read-only queue, partition, and global checks on the restored
   database. Use authorized audited repairs only for exact, in-policy recounts;
   they correct counters/heads, not missing business records or external effects.
5. Resume coordinator, recovery, worker, and publisher roles in the application's
   controlled rollout. Observe lease takeover, backlog, retries, and downstream
   deduplication. Reinspect after recovery commits before restoring full traffic.

Related: [0026](../decisions/postgres.md#decision-0026),
[0046](../decisions/runtime.md#decision-0046),
[0047](../decisions/runtime.md#decision-0047), and
[0054](../decisions/lifecycle.md#decision-0054).

The [metrics and recovery drills](metrics-and-drills.md) exercise coordinator loss,
stalled handoffs, handler-budget exhaustion, publisher outages, and bounded recovery
shutdown against disposable PostgreSQL fixtures. Deployment-specific rehearsals
and restored external-effect reconciliation remain application owned.


## Configure live retry backoff

Applications may keep their own `WorkerDecisions::retry_delay` callback or
explicitly wrap their event decisions in runtime `BackoffDecisions` (decision
[0089](../decisions/lifecycle.md#decision-0089)). Construct core `RetryBackoff` with
application-chosen positive initial and maximum ceilings and provide a
`RetryJitterSource` that returns fresh application-owned fractions. Assign the
adapter to `ClaimWorker::decisions`; no other worker constructor changes.

The adapter delegates success/failure/cancellation events and replaces only the
wrapped delay callback. It uses the started attempt number for capped exponential
growth and equal jitter between the rounded-up half ceiling and full ceiling.
Zero and `u64::MAX` select endpoints for deterministic tests; a fixed production
source does not supply jitter. The source must be thread safe, quick,
nonblocking and nonpanicking; keep application identities and mutation tokens
out of randomness inputs exposed to diagnostics. No RNG is installed by core.

The worker samples only for a reported retryable result with remaining attempt
budget. A computed delay does not authorize execution: PostgreSQL rechecks lease,
cancellation and business deadline. A refused delay retains the existing fenced
recovery path. Handler-budget exhaustion still has no reported outcome and does
not use this live retry adapter. Recovery batch delays remain application inputs.
This policy does not retry PostgreSQL deadlocks or unknown provider outcomes.


## Configure admission transaction-conflict retry

PostgreSQL `PostgresAdmissionRepository::with_transaction_retry` (decision
[0090](../decisions/retries.md#decision-0090)) accepts explicit total
attempts, validated backoff ceilings and an application-owned
`Arc<dyn TransactionRetryJitter>`. The existing `new(pool)` makes one attempt.
Choose bounded values for the deployment and a quick, nonblocking, nonpanicking
sample source. An enclosing application timeout can bound the entire admission
future; dropping it during backoff starts no later transaction.

The adapter repeats only PostgreSQL serialization/deadlock errors that state the
transaction aborted. It rebuilds admission from original input and revalidates
current policy/deadline under normal locks. It does not retry connection errors,
statement timeouts, generic unavailable results or unknown commit outcomes.
Resolve an uncertain admission by repeating the same job ID and immutable input
through the normal idempotent API. No handler or publisher is called by retries.
Coordinator acquire/renew, ring preparation and claim also accept explicit
`with_transaction_retry(pool, policy)` configuration under
[0091](../decisions/retries.md#decision-0091). Configure each adapter at
composition time. A claim retains its candidate, fence and token only while the
server has confirmed that each failed transaction aborted; after an unavailable
result escapes, use a fresh token for a new dispatch. Backoff can outlive a fence,
so normal stale/blocked outcomes remain expected.


Worker attempt-start, unstarted decline and started lease-renewal repositories
also offer `with_transaction_retry(pool, policy)` under
[0092](../decisions/retries.md#decision-0092). Configure them independently
when composing the application. Each retry retains the original claim/attempt
and token and reloads current gates; it does not extend handoff eligibility or
reset the maximum lease lifetime. Normal stale/blocked/unchanged results are not
retried. Existing recovery construction remains single-attempt and does not
replay a batch that may already contain committed work.

The handler timeout starts only after start authorization and does not bound
database calls or transaction-backoff waits. Set application-level operation
budgets and PostgreSQL pool/query timeouts accordingly. A delayed start may
legitimately refuse an expired handoff, changed hold/rate/mode or cancellation;
retain normal decline/recovery handling. An unavailable or already-started result
never authorizes another handler call. Resolve durable state using existing
inspection/idempotent APIs and safe recovery rather than guessing an outcome.


Terminal completion (including success/failure aliases and started cancellation)
and live retry scheduling accept the same explicit constructor under
[0093](../decisions/retries.md#decision-0093). Preserve the original started
attempt and encoded event when resolving completion; matching same-outcome
repeats return the stored receipt. The adapter repeats only the aborted database
transaction, never the handler or event encoder. Success still wins over a
requested cancellation, while failure/acknowledgement retain their normal gates.

Keep job-attempt budgets distinct from transaction-attempt limits. Live retry
retains the application's chosen delay and computes readiness using fresh
PostgreSQL time after each backoff. It does not select a second application delay
or charge another job attempt. A cancellation, completed job, expired lease or
insufficient deadline window may refuse retry after the wait; use the returned
normal outcome rather than resetting state or replaying the handler.


Application cancellation and expiry accept explicit transaction retry policies
under [0095](../decisions/retries.md#decision-0095), including scoped
adapters supplied to the existing management lifecycle constructor. Keep the
original authenticated command, actor/reason, encoded event and outbox limits.
Configure operation deadlines to include database waits and bounded backoff;
HTTP authorization still belongs to the application and precedes adapter calls.

A cancellation may discover that an unstarted lease began during backoff and
return Requested, preserving the live lease for worker acknowledgement/recovery.
Expiry may return Leased, NotDue, AlreadyTerminal or the stored expiry receipt
after a competing transition. Treat these as ordinary current-state outcomes.

Expiry retries one candidate transaction only. Global and partition passes can
commit earlier candidates before a later failure; an unavailable pass is not a
rollback of the whole batch. Inspect current state or issue a new bounded pass
through normal APIs. Do not replay external work or infer that a returned batch
error undid already committed outbox intent. Discovery itself stays single-attempt.


All six lifecycle recovery repositories now accept explicit transaction retry
policies under [0096](../decisions/retries.md#decision-0096): expired
handoff, started retry, exhausted budget, insufficient window, leased deadline and
leased cancellation. Supply configured repositories to the existing RecoveryRunner;
the runner does not choose a numeric policy or install a jitter source. Preserve
application operation and cycle budgets around database waits/backoff.

Each adapter retries a confirmed-aborted candidate transaction. Discovery and
whole passes are never retried internally. Revalidation may skip a replaced token,
a live lease, cancellation, or changed deadline/retry window. A failure reason
never silently becomes cancellation or expiry; the next normal recovery category
handles the current state. Started retry readiness uses fresh PostgreSQL time and
the original application delay, without another job attempt or rate charge.

Earlier candidates and categories can commit before a later failure. Recovery
observations describe returned batch results, so a failed batch cannot provide
an exact count of unreturned earlier commits. Inspect durable state or issue the
next bounded pass normally. Do not reset counters, replay a handler, or treat a
cycle error as an atomic rollback of all recovery work.


## Configure create-only bootstrap retries

`PostgresPartitionProvisioner` and `PostgresCapacityProvisioner` accept explicit
`with_transaction_retry(pool, policy)` configuration under
[0100](../decisions/retries.md#decision-0100). Applications own setup
authorization, trusted bounded actor identity and operation deadlines. Actor
validation precedes database work. Existing `new` remains single-attempt.

Every confirmed-abort retry keeps the original validated initial policy/limit.
Creation and its correctly scoped audit commit together once. A competing matching
creator yields AlreadyPresent; a different current configuration yields the
existing conflict error. Neither result resets admitted jobs, pending counts,
queues, mode, coordinator or policy versions. An initial policy changed later
through a supported control can conflict with an old bootstrap request: inspect
and use the appropriate audited control rather than treating provisioning as an
update. Unknown commit errors do not authorize automatic retries; ordinary
create-only matching/conflict semantics still resolve repeated setup safely.


## Optional bounded wake advice

Under [0103](../decisions/runtime.md#decision-0103), applications can construct
`PartitionWakeHints` with `PostgresInspectionRepository` as its read source, an
explicit `EligibilityLimit`, positive read timeout and positive minimum delay.
Pass it to `PartitionRunner::run_with_wake_hints` or
`PartitionPool::run_with_wake_hints`. Existing `run` entry points retain polling;
there is no installed global source or default scan/timer profile. A pool validates
all lane timing settings before any lane dispatches. The minimum delay must not
exceed any participating lane's idle delay.

The source reads at most the configured active prefix plus one lookahead. It
returns an opportunity only for a complete prefix, combining pending/retry
readiness with provider/shared-user slots and excluding non-timed blockers or
opportunities at/after the business deadline. A missing partition, empty/partial
sample, held/leased head or unavailable read supplies no release-time promise.
Neither the read nor its result changes credit, cursor, capacity, leases, rate
slots, lifecycle or audit. Keep normal lease/lifecycle recovery running.

The runtime queries after idle/rate-blocked results or at the already configured
pause after the maximum consecutive continuations. Earlier continuations stay
prompt without hint reads; a scan bound alone never means idle. Advice uses a
database-relative duration and a local monotonic timer, avoiding comparisons with
the application's wall clock. The hint-read timeout is capped by the remaining
polling interval, and read time counts toward that interval. A due hint uses the
minimum delay after the read; even that floor cannot extend the original polling
deadline. Missing, malformed, incomplete, timed-out or failed hints retain the
original deadline. Old or far-future hints cannot suppress periodic fenced scans.

Each eligible lane may issue one bounded hint read per configured pause. Select
pool/query budgets for the actual deployment; finite functional tests do not
establish a suitable production read rate, scan budget or latency SLO. Hint reads
run outside the local dispatch mutex and writer transactions, so a stalled read
cannot retain dispatch authority or prevent sibling dispatch. The stop receiver
interrupts hint reads and sleeps; pool shutdown/error handling still drains
started workers through existing completion/recovery rules. A hint error does
not become a scheduling error or authorize executing a handler.

Diagnose slow progress through normal partition/queue/job observations. Check
sample completeness and configured polling/continuation budgets before tuning
hints. Do not replace fences or edit readiness/rate state to match an observation.
Redis cache/projection/rebuild remains separate; enabling hints does not install
Redis or make an external cache authoritative. Dedicated load testing remains
deferred under 0094.
