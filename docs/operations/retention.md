# Payload retention and bounded maintenance

[Decision 0084](../decisions/lifecycle.md#decision-0084) implements opt-in global
payload scrubbing. Applications choose both windows; there is no default TTL or
HTTP route. Authorize access to the maintenance repository separately from read
and partition management access. One policy applies to the dedicated scheduler
database. Do not share a runner across databases with different policies.

## Configure and run

Use `PostgresRetentionRepository` with the application's `PgPool`. For a single
pass, call the core `RetentionRepository::scrub` with a `RetentionCommand`:

- Choose `TerminalJobPayload` or `PublishedOutboxBody`.
- Supply `RetentionWindow::new(application_window)` and
  `RetentionLimit::new(application_candidate_budget)` (1–100).
- Supply a trusted `ActorId` and application `ErrorCode` reason.
- Start with `after: None`, follow each returned `next`, and restart from `None`
  after an exhausted sweep. Pass the entire cursor back unchanged, including
  `sweep_started_at`. Each sweep freezes its age threshold so newly eligible
  rows wait for the next sweep. Keep cursors independent between classes and
  start a fresh sweep if the retention window changes. An `InvalidCursor`
  result means the timestamps or the sweep cutoff cannot be represented
  at the required precision and range. Restart that class from `None`.

For continuous operation, construct `RetentionRunSettings::new` with optional
terminal-payload and published-body windows, the candidate limit, pass timeout,
pass delay, and error retry delay. `None` retains that class indefinitely; at
least one class must be enabled. Windows are positive whole microseconds through
36,500 days; runtime timeout/delays are positive and at most one day. Then create
`RetentionRunner::new(repository, settings, actor, reason)` and call
`run(&mut stop_receiver)` using an application-owned Tokio watch channel.
The runner alternates enabled classes and always delays between bounded passes.
Use a separately budgeted maintenance pool and PostgreSQL statement/lock timeouts
appropriate to the deployment. Neither the library nor migration picks business
windows, throughput or connection budgets.

Upgrade all admission readers before enabling scrubbing. Older readers safely
reject matching admission retries after scrubbing because their content is gone.
Lifecycle writers can remain unchanged: a database trigger records terminal time.
Existing terminal records start their terminal window at migration time, not
admission time. New events already published before migration retain their actual
publication timestamp and can become immediately eligible under an explicit policy.
Replaying migrations does not scrub anything or move terminal anchors. The
forward migration backfills terminal anchors and builds indexes using normal
transactional migration locks; budget that upgrade separately from bounded
runtime maintenance.

## Interpret a pass

`examined` is the bounded candidate prefix; `scrubbed` and `skipped` sum to it.
`removed_bytes` counts removed local content bytes, not reclaimed disk space.
Reports contain no payloads. A full prefix returns a continuation hint even if
all candidates were skipped. It can lead to an empty page. A locked or unpublished
oldest row is revisited on the next sweep rather than blocking later candidates.
There is no exact global remaining count or proof that maintenance is complete.

Job payloads require a terminal unleased job and no unpublished event for that
job. Published-body cleanup also requires a terminal unleased parent and no live
publication claim. Active/retry/leased/sidelined work and unpublished bodies are
preserved. Body and job windows are independent: publishing an old job does not
shorten the new publication window. A recent or blocked record can remain intact
longer than its configured minimum window; a window is not a guaranteed erasure
SLA. Shortening a configured window permits earlier cleanup on the next pass;
lengthening it cannot restore content already scrubbed.

Every changed record has an atomic `job-payload-scrubbed` or
`outbox-body-scrubbed` audit with actor/reason, scope/job, window in microseconds,
removed content size, and the delivery ID for body cleanup. Empty original
payloads/bodies are still marked and audited, with zero removed bytes. Skips and
repeats add no audit. Audit failure rolls back the whole pass. Timeouts and
connection errors may hide a committed pass; replay safely, without adding
unreturned counts to an assumed durable total. Shutdown waits for an in-flight
pass to return or time out. Restart safely begins new sweeps.

## Retained data and operational boundaries

Job IDs, immutable metadata, payload kind/version and SHA-256 content digests,
lifecycle information, delivery identities/history, audit, policy and queue/rate
state remain indefinitely. Matching admission retries remain AlreadyPresent
(with SHA-256 content comparison after scrubbing); different immutable input
conflicts. Digests retain equality/guessing information and are sensitive
metadata. Repeated lifecycle commands and delivery inspection retain their
stable results. Scrubbing is not cancellation, expiry, archival or job deletion.

References are cleared locally; deleting the referenced application object is
application owned. No provider call, lifecycle event, FIFO movement, reservation,
quota, credit, or rate update occurs. Existing management inspection returns
metadata only and its HTTP/OpenAPI contract is unchanged.

Scrubbing is a logical database update. Backups, WAL, replicas and MVCC dead
versions can retain old content. Applications own backup retention, restore
procedures, vacuum capacity and any stronger erasure requirements. Indefinitely
retained metadata still grows; row deletion, audit pruning and metadata archival
require a separate contract preserving deduplication/reconciliation guarantees.
Before cutover, measure maintenance transaction time, lock waits, WAL, vacuum,
index growth and pool pressure under representative concurrent workloads.

Reproduce focused checks using the repository's disposable PostgreSQL fixture:

```sh
cargo test -p wdrr-scheduler-core --test retention
cargo test -p wdrr-scheduler-postgres --test retention_postgres -- --ignored --test-threads=4
cargo test -p wdrr-scheduler-runtime --test retention_runner
```

These fixtures establish bounded/safe behavior, not production throughput or a
complete deployment restore/erasure drill.

A [concurrent retention comparison](../../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md)
also runs synthetic history plus admission, cancellation, admission retries and
publication with maintenance off/on in independent disposable containers. The
small profile is part of the ignored PostgreSQL suite; bounded larger profiles
are opt-in. Read its configuration, measurement boundaries and remaining
representative-workload/SLO/storage-validation gaps before interpreting results.


The comparison now supports repeated alternating trials, low/high/mixed content
entropy, producer pacing and a bounded post-cleanup statistics interval. Actual
SQLx acquisition events are separate from sampled database waits; neither supplies
exact per-query database time. A deterministic interruption drill checks rollback
and restart with fresh cursors while admission/cancellation/publication progress.
See the linked load notes for commands, captures, observer limits and the distinction
between task restart and OS-process/database failover testing.


## Configure atomic pass retries

`PostgresRetentionRepository::with_transaction_retry(pool, policy)` optionally
retries a confirmed-aborted bounded pass under
[0097](../decisions/retries.md#decision-0097); `new` stays single-attempt.
Keep the original class/window/limit/cursor and trusted actor/reason across the
operation. Include database waits and backoff in the runner pass timeout and
application operation budget. Maximum candidate work is attempts × limit.

Every attempt uses fresh database time, bounded discovery and locked blocker
checks. A later attempt can see different candidates or skip newly locked or
blocked records. All content/digest/audit writes in an aborted attempt roll back
together. Returned counts, removed bytes and continuation describe only the
committed attempt; an exhausted operation returns no batch. A competing committed
scrub is retained and must not be counted again. Unknown commit errors do not
qualify for automatic retry; use ordinary idempotent sweeps without inferring
exact unreturned totals. No scheduling locks, external-object deletion or default
retention windows are added. Load/storage acceptance remains deferred under 0094.
