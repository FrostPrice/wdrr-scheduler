# Lifecycle, delivery and retention

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0033 — Successful completion and transactional outbox](#decision-0033)
- [0034 — Terminal failure completion](#decision-0034)
- [0035 — Fenced outbox publication](#decision-0035)
- [0036 — Unleased job expiry](#decision-0036)
- [0037 — Expired started-lease retry recovery](#decision-0037)
- [0038 — Exhausted started-lease recovery](#decision-0038)
- [0039 — Leased business-deadline expiry](#decision-0039)
- [0040 — Application cancellation request](#decision-0040)
- [0041 — Leased cancellation recovery](#decision-0041)
- [0042 — Worker retry after a started attempt](#decision-0042)
- [0048 — Terminal recovery for an insufficient retry window](#decision-0048)
- [0049 — Audited user queue hold](#decision-0049)
- [0050 — Prompt cancellation before attempt start](#decision-0050)
- [0051 — Started cancellation acknowledgement](#decision-0051)
- [0054 — Shutdown after a fenced claim](#decision-0054)
- [0059 — Application and partition expiry](#decision-0059)
- [0081 — Application timeouts and the handler execution budget](#decision-0081)
- [0082 — Optional quarantine and retention enhancements](#decision-0082)
- [0083 — Required retention, optional quarantine](#decision-0083)
- [0084 — Bounded payload retention](#decision-0084)
- [0089 — Bounded jittered retry backoff](#decision-0089)
- [0116 — Order outbox claims by next eligibility](#decision-0116)

<a id="decision-0033"></a>
## 0033 — Successful completion and transactional outbox

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0033-context"></a>
### Context

After [attempt start](postgres.md#decision-0029), a successful external
result still needs a durable, token-fenced transition. Releasing the lease
without advancing the user FIFO, exact pending counters, and the outbox in
one commit would lose work or publish an event for an uncommitted result.

<a id="decision-0033-decision"></a>
### Decision

- `SuccessCompletionRepository::complete_success` accepts the started attempt,
  an application-encoded `SuccessEvent`, and validated `OutboxLimits`. The
  event type, payload version, and opaque body remain application supplied.
  The adapter checks body size before inserting a new event; it does not log
  or interpret the body.
- The PostgreSQL transaction locks global capacity, partition, user queue,
  and job in that order. It verifies the current worker token, committed
  attempt marker and count, FIFO head, lease, business deadline, and absence
  of a cancellation request. A late or stale worker cannot complete the job.
- A successful transition marks the job succeeded, clears its lease fields,
  advances the queue to the next active sequence, resets credit if the queue
  becomes empty, decrements user, partition, global, and in-flight counters,
  and inserts one outbox row and audit entry. A final database-time check
  rolls back the transaction if the lease or business deadline passed during
  its writes.
- The delivery ID is a SHA-256 digest of a domain-separated job ID and
  transition version. It is stable and fits the public identifier bound.
  Outbox `(job_id, transition_version)` is unique. A repeated completion
  returns the committed delivery ID and version without another state change
  or outbox row. An uncertain commit can be resolved through that readback.

<a id="decision-0033-consequences-and-remaining-work"></a>
### Consequences and remaining work

PostgreSQL tests cover FIFO advancement, exact counters, concurrent duplicate
completion, stale and unstarted attempts, body-size rejection, outbox failure
rollback, delayed outbox writes, cancellation, and business expiry. This
slice handles success only. Retry, terminal failure, cancellation, expiry,
post-start lease recovery, outbox publication and acknowledgement, and the
worker loop remain open. External calls still occur outside transactions;
no exactly-once execution guarantee is implied.

See the [outbox boundary](contracts.md#decision-0008),
[body limit](contracts.md#decision-0009),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0034"></a>
## 0034 — Terminal failure completion

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0034-context"></a>
### Context

A started attempt can return a definitive failure that must end the job. The
transition needs the same lease fencing, FIFO advancement, exact counters, and
outbox atomicity as successful completion.

<a id="decision-0034-decision"></a>
### Decision

- `FailureCompletionRepository::complete_failure` accepts a `StartedAttempt`,
  an application-encoded `FailureEvent`, and `OutboxLimits`. The application
  chooses the event type, version, and opaque body. This operation is for a
  terminal failure; retryable results require a separate retry transition.
- PostgreSQL uses the same locked completion path as success and writes state
  `failed` and audit action `job_failed`. It checks current token, start marker,
  FIFO head, cancellation, business deadline, and lease validity. It clears
  the reservation, advances the FIFO, decrements pending and in-flight counts,
  and inserts one deterministic outbox event in the transaction.
- A repeated failure returns its committed delivery ID and transition version.
  A success call after failure, or a failure call after success, returns
  `StaleLease` and cannot insert a second event.

<a id="decision-0034-consequences-and-remaining-work"></a>
### Consequences and remaining work

The same outbox event and delivery ID are available after an uncertain commit.
The application must choose a generic, public-safe event body and deduplicate
delivery by ID. Retry policy, retry waits, cancellation, expiry, post-start
lease recovery, and publication remain separate Milestone 4 work.

See [successful completion](#decision-0033), the
[outbox boundary](contracts.md#decision-0008), and the
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0035"></a>
## 0035 — Fenced outbox publication

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0035-context"></a>
### Context

Terminal transitions write events to PostgreSQL, but a publisher must deliver
them without holding a database transaction across an external transport call.
Multiple replicas may poll the same backlog, and a stalled publisher can outlive
its claim. An acknowledgement from that old claim must not mark a newer claim
as published.

<a id="decision-0035-decision"></a>
### Decision

- A forward migration adds `claim_generation` and `claim_expires_at` to outbox
  rows. Existing unpublished rows remain immediately eligible. The migration
  is safe to replay on the same schema.
- `PostgresOutboxDispatcher::dispatch_one` claims at most one eligible
  unpublished row in creation order using `FOR UPDATE SKIP LOCKED`. PostgreSQL
  time determines claim expiry. A claim increments the row generation and
  commits before the application-supplied `OutboxPublisher` runs. The caller
  supplies a whole microsecond lease between one microsecond and 24 hours;
  there is no default.
- A successful transport call is acknowledged only if its generation is still
  current, the claim has not expired, and the row remains unpublished. A failed
  call leaves its claim until expiry so other eligible rows can progress. The
  event body and stable delivery ID are read from the committed row without
  re-encoding or applying a new-event body-size limit.
- A crash after transport acceptance and before acknowledgement, or a claim
  timeout during a slow publish, can repeat the same delivery ID. Consumers
  must deduplicate. `LeaseLost` reports a successful transport call that could
  not be acknowledged; it does not claim the transport was rolled back.

<a id="decision-0035-consequences-and-remaining-work"></a>
### Consequences and remaining work

The adapter performs one dispatch per call. The [runtime loop](runtime.md#decision-0043)
now provides configurable polling cadence and sequential publication lanes.
Poison-event handling, metrics, and retention policy remain open. Database tests
cover failure and retry after claim expiry, progress past a failed row,
durable acknowledgement, a publisher call outside the claim transaction,
and takeover of an expired claim.

See the [publisher boundary](contracts.md#decision-0008),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0036"></a>
## 0036 — Unleased job expiry

Status: Accepted Milestone 4 implementation slice; extended by [0059](#decision-0059).

<a id="decision-0036-context"></a>
### Context

A business deadline can pass after admission, including while a job waits
behind another FIFO head. Pending quota must be released and an application
event written once. An active worker lease may have contacted a provider, so
its expiry needs a separate uncertainty policy.

<a id="decision-0036-decision"></a>
### Decision

- `ExpiryRepository::expire_due` accepts a positive bounded batch limit, one
  application-encoded event for the batch, and `OutboxLimits`. Each outbox
  envelope includes its own job ID and transition version. The caller chooses
  the event type, payload version, and opaque body.
- PostgreSQL discovers due `pending` and `retry_wait` jobs in deadline order.
  Each candidate is rechecked using database time under the global capacity,
  partition, queue, and job locks. A competing claim, completion, or reaper
  may win; such a candidate is skipped without changing state.
- Expiry marks a job terminal, advances the FIFO head only when that job was
  the head, decrements queue, partition, and global pending counts once, and
  inserts a deterministic outbox event and audit row in the same transaction.
  It does not change in-flight reservations because it never touches leased
  work. An empty queue loses its remaining deficit and funded-visit marker.
- Each candidate commits independently so the batch does not hold shared
  locks while it scans other jobs. A later candidate's error may follow
  earlier committed expiries; rerunning the operation is safe.

<a id="decision-0036-consequences-and-remaining-work"></a>
### Consequences and remaining work

The reaper can remove an expired non-head job without allowing later work to
overtake the current head. Database tests cover FIFO movement, exact counters,
leased-job exclusion, outbox failure rollback, and competing reapers. Expiry
of leased work is handled by [0039](#decision-0039).
Application-issued single-job and partition-scoped expiry now share this
transaction as described in [0059](#decision-0059).

See the [active design](../0002-wdrr-scheduler-design.md),
[transactional outbox](#decision-0033), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0037"></a>
## 0037 — Expired started-lease retry recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0037-context"></a>
### Context

An attempt whose worker lease expires after its start marker has an uncertain
external result. Its in-flight reservation must not remain held forever, while
the job must retain its FIFO position if another attempt is allowed.

<a id="decision-0037-decision"></a>
### Decision

- A bounded PostgreSQL adapter discovers expired started leases with remaining
  attempt budget, no cancellation request, and an unelapsed business deadline.
  The caller supplies a positive retry delay and a `RetryPolicy`. This slice
  does not define failure classification, backoff, or jitter defaults.
- Each candidate is rechecked under partition, queue, and job locks. The job
  must still be the FIFO head, have the same lease token, and have a started
  marker. Recovery moves it to `retry_wait` with `ready_at` after database time
  and before its business deadline, clears lease fields, increments transition
  version, and releases one partition in-flight reservation. Pending quota,
  attempt count, and FIFO head remain unchanged. An audit row records recovery.
- Concurrent reapers are once-only through the row locks and token check.
  The old worker cannot complete through its former token. Jobs with exhausted
  attempts, elapsed deadlines, cancellation, or insufficient time for the
  supplied delay remain for separate terminal lifecycle recovery. Exhausted
  attempts are handled by [0038](#decision-0038),
  and insufficient retry windows by [0048](#decision-0048).

<a id="decision-0037-consequences-and-remaining-work"></a>
### Consequences and remaining work

This transition is safe to run repeatedly but is only one part of post-start
recovery. Terminal recovery, application-driven retry, a worker loop, and
operational retry timing policy remain open.

See [active design](../0002-wdrr-scheduler-design.md),
[retry value contract](contracts.md#decision-0006), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0038"></a>
## 0038 — Exhausted started-lease recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0038-context"></a>
### Context

An expired started lease has an uncertain external result. Once its started
attempt count reaches the configured budget, retry cannot release its permit
or unblock the user FIFO. A terminal transition must also record a durable
application delivery intent.

<a id="decision-0038-decision"></a>
### Decision

- `ExhaustedLeaseRecoveryRepository::fail_exhausted` scans a bounded number of
  expired started leases whose attempt count reaches a caller-supplied
  `RetryPolicy`. It only selects jobs with an unelapsed business deadline and
  no cancellation request. The application supplies one opaque failure event
  and `OutboxLimits` for the batch.
- PostgreSQL rechecks each candidate under global capacity, partition, user
  queue, and job locks in that order. It checks the discovered lease token,
  current FIFO head, attempt marker, budget, deadline, and counters. It marks
  the job `failed`, clears the lease, advances FIFO, releases the partition
  in-flight reservation, decrements user, partition, and global pending
  counts, and writes a deterministic outbox delivery and audit row in one
  transaction. A deadline crossing during the write rolls the transaction
  back so leased-deadline expiry can handle it.
- Competing reapers are once-only. A late worker cannot complete with the
  cleared token. Outbox failure rolls the entire terminal transition back.

<a id="decision-0038-consequences-and-remaining-work"></a>
### Consequences and remaining work

This closes the exhausted-budget case after a started lease expires. Leased
business expiry is handled by [0039](#decision-0039).
Cancellation and insufficient-window recovery are now separate implemented
paths. Application retry policy remains caller-owned. The event body
is application encoded; the scheduler does not infer an external outcome.

See [started-lease retry recovery](#decision-0037),
[terminal failure completion](#decision-0034), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0039"></a>
## 0039 — Leased business-deadline expiry

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0039-context"></a>
### Context

The unleased expiry reaper cannot release a job whose worker lease may still
be active. A business deadline can pass while a claim is unstarted or after an
attempt marker. The deadline must eventually advance FIFO, free all durable
reservations, and produce one application event.

<a id="decision-0039-decision"></a>
### Decision

- `LeasedExpiryRepository::expire_due` takes a bounded batch limit, an
  application-encoded expiry event, and `OutboxLimits`. It considers leased
  jobs only after both their business deadline and worker lease have elapsed.
  A cancellation request is left for the separate cancellation transition.
- PostgreSQL discovers due jobs without locks and rechecks each candidate
  under global capacity, partition, user queue, and job locks. It verifies
  the discovered lease token, FIFO head, current deadlines, counters, and
  cancellation flag. Started and unstarted claims both qualify.
- The transaction marks the job `expired`, clears lease fields, advances FIFO,
  decrements user, partition, and global pending counts, releases one
  in-flight reservation and, for an unstarted claim, one unstarted reservation.
  It writes one deterministic outbox event and audit row. Competing reapers
  and late workers cannot repeat the transition. An outbox failure rolls back
  all state changes.
- Leased deadline expiry and exhausted-attempt failure share the terminal
  transaction's lock and counter path. Their eligibility, terminal state,
  and audit action remain distinct.

<a id="decision-0039-consequences-and-remaining-work"></a>
### Consequences and remaining work

The scheduler now has bounded deadline expiry for leased and unleased jobs.
An external result remains uncertain after a started lease expires, so the
application must reconcile or deduplicate the event as appropriate. Explicit
cancellation, application-issued expiry, insufficient retry-window recovery,
and the worker loop remain open.

See [unleased expiry](#decision-0036),
[exhausted-lease recovery](#decision-0038), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0040"></a>
## 0040 — Application cancellation request

Status: Accepted Milestone 4 implementation slice; lease behavior amended by
[0050](#decision-0050) and
[0051](#decision-0051). Superseded by: none.

<a id="decision-0040-context"></a>
### Context

An application needs an idempotent command to stop queued work. It can
terminalize an unleased job immediately, but a leased job may already be in
an external call. Its active reservation cannot be released on the command
alone.

<a id="decision-0040-decision"></a>
### Decision

- `CancellationRepository::cancel` accepts a stable job ID, validated actor
  ID and reason code, application-encoded cancellation event, and
  `OutboxLimits`. This slice does not add an optional expected lifecycle
  version; that remains part of later command-policy work.
- PostgreSQL discovers the job's partition and queue, then locks global
  capacity, partition, queue, and job in that order and revalidates identity.
  For `pending` or `retry_wait`, cancellation marks `cancelled`, advances the
  FIFO only if this job was its head, decrements user, partition, and global
  pending counts, and inserts one deterministic outbox event and audit row in
  the same transaction. A repeat returns the committed delivery ID and
  transition version. A competing terminal outcome is reported without a
  second transition.
- For a started `leased` job, the command sets `cancellation_requested` and
  writes one audit row. A repeat returns `AlreadyRequested`. The lease, FIFO,
  and reservations remain until a worker or recovery transition safely
  resolves them; the command does not claim the provider call was stopped.
  Attempt-start, failure-completion, and retry guards reject a requested job;
  confirmed success can now win as described in
  [0051](#decision-0051). An
  unstarted lease now follows the immediate terminal path in
  [0050](#decision-0050).
- Audit records retain the generic actor and reason code. Event bodies remain
  application owned, bounded, and opaque to the scheduler.

<a id="decision-0040-consequences-and-remaining-work"></a>
### Consequences and remaining work

Unleased cancellation is terminal and idempotent. As amended by
[0050](#decision-0050), an unstarted lease can also be
terminalized immediately. A started leased cancellation is a
durable request whose terminal transition and outbox event are handled by
[0051](#decision-0051) after a non-success
worker result or [0041](#decision-0041) after lease
expiry. Optional lifecycle-version checks, application-issued expiry, and
retry policy remain open.

See [active design](../0002-wdrr-scheduler-design.md),
[unleased expiry](#decision-0036), and
[leased deadline expiry](#decision-0039).

<a id="decision-0041"></a>
## 0041 — Leased cancellation recovery

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

<a id="decision-0041-context"></a>
### Context

An application cancellation request on a started leased job blocks completion,
but it does not release an active worker's reservation. The job
must eventually leave the FIFO even if that worker disappears. A started
attempt may have reached an external provider, so the terminal event cannot
claim that the call was undone.

<a id="decision-0041-decision"></a>
### Decision

- `LeasedCancellationRecoveryRepository::recover_requested` scans at most a
  bounded number of leased jobs with `cancellation_requested` and an expired
  worker lease. It accepts one application-encoded cancellation event and
  `OutboxLimits` for the batch. Business deadline and attempt count do not
  override an explicit cancellation request in this path.
- PostgreSQL discovers candidates without locks and rechecks each under
  global capacity, partition, user queue, and job locks. It verifies the
  discovered lease token, request flag, expired lease, FIFO head, and exact
  counters. Started claims and unstarted requests persisted before
  [0050](#decision-0050) both qualify.
- In one transaction it marks the job `cancelled`, clears its lease, advances
  FIFO, decrements user, partition, and global pending counts, releases one
  in-flight reservation and any unstarted reservation, and writes a
  deterministic outbox event and audit row. The earlier request audit retains
  the application actor and reason. Competing reapers are once-only, and an
  outbox failure rolls back the terminal transition.
- This path shares the lock order and terminal counter transaction with
  exhausted-attempt failure and leased deadline expiry. Their eligibility,
  terminal states, and audit actions remain distinct.

<a id="decision-0041-consequences-and-remaining-work"></a>
### Consequences and remaining work

Requested leased cancellations have a bounded terminal path after lease
expiry. A started attempt's external result remains uncertain, so consumers
must interpret the application event accordingly. A live worker can now
[acknowledge a request](#decision-0051) after a
non-success result. Optional lifecycle-version checks and application-issued
expiry remain open.

See [application cancellation request](#decision-0040),
[leased deadline expiry](#decision-0039), and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0042"></a>
## 0042 — Worker retry after a started attempt

Status: Accepted Milestone 4 implementation slice. Superseded by: none.

[0070](operations.md#decision-0070) adds an application-authorized, audited delay
override for an observed retry cycle without changing this worker transition.

<a id="decision-0042-context"></a>
### Context

A worker can receive a retryable outcome while its started attempt still owns
the lease. Waiting for lease expiry holds provider capacity unnecessarily.
The worker needs a fenced way to release that capacity and retain the FIFO head.

<a id="decision-0042-decision"></a>
### Decision

- `RetryRepository::schedule_retry` accepts the committed `StartedAttempt`,
  a bounded attempt policy, and a positive caller-selected delay. Failure
  classification and jitter selection remain application policy.
- PostgreSQL locks the partition, user queue, and job, checks the worker and
  lease token, attempt marker and number, retry budget, cancellation request,
  business deadline, and current lease. A retry must become ready before the
  deadline.
- In one transaction it moves the job to `retry_wait`, clears the lease and
  marker, increments its transition version, releases one in-flight permit,
  and records an audit entry. It preserves pending counters and FIFO position.
  Repeated or late calls return a stale lease outcome without another release.
- This transition records no terminal outbox event. The eventual terminal
  result still writes its event through the terminal transaction.

<a id="decision-0042-consequences-and-remaining-work"></a>
### Consequences and remaining work

The worker can promptly release a retryable started attempt. The caller must
choose a delay and classify the handler result; no worker loop or jitter
policy is included. A retry after an uncertain external result may repeat the
provider call, so the application's idempotency policy still applies.

See [started-lease recovery](#decision-0037) and
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0048"></a>
## 0048 — Terminal recovery for an insufficient retry window

Status: Accepted Milestone 4 implementation slice.

<a id="decision-0048-context"></a>
### Context

An expired started lease may still have attempt budget while the
application-supplied retry delay no longer fits before its business deadline.
The started-lease retry adapter correctly leaves this job untouched, but
exhausted-budget and deadline reapers do not yet select it. Without a separate
terminal transition, it retains its in-flight reservation and FIFO head until
the business deadline passes.

<a id="decision-0048-decision"></a>
### Decision

`InsufficientWindowRecoveryRepository::fail_insufficient_window` scans a
bounded number of expired started leases with a positive prior attempt count,
remaining retry budget, no cancellation request, and an unelapsed business
deadline. It uses the same positive caller-supplied retry delay as the
started-lease reaper. A lease is eligible when its deadline is no later than
database time plus that delay. Submicrosecond fractions are truncated to the
same PostgreSQL microsecond precision used by started-lease retry recovery.

For each candidate, PostgreSQL rechecks the token, FIFO head, attempt marker,
budget, deadline, and insufficient window under global capacity, partition,
queue, and job locks. A successful transaction marks the job `failed`, clears
the lease, advances FIFO, releases in-flight and pending counts, and records a
deterministic outbox event and audit row. An expired business deadline routes
to the separate leased-deadline reaper. A cancellation request routes to the
leased-cancellation reaper. Competing reapers and late workers cannot repeat
the transition.

The [continuous recovery runner](runtime.md#decision-0047) invokes
this category after exhausted-budget recovery and before started-lease retry
recovery, using a caller-supplied event body for this failure reason.

<a id="decision-0048-consequences"></a>
### Consequences

An expired started attempt does not hold capacity or block its FIFO solely
because the selected retry delay cannot fit. This terminal result does not
assert whether the external provider call succeeded. The application still
owns failure classification, retry timing, and an idempotent external request
strategy. See [0037](#decision-0037),
[0038](#decision-0038), and the
[active design](../0002-wdrr-scheduler-design.md).

<a id="decision-0049"></a>
## 0049 — Audited user queue hold

Status: Accepted implementation slice.

<a id="decision-0049-context"></a>
### Context

The active design permits an operator to pause one user FIFO without removing
its jobs or charging a different quota. Ring preparation and claim already
exclude queues whose durable `held` flag is set. The repository lacked an
audited command to change that flag.

<a id="decision-0049-decision"></a>
### Decision

The core exposes a transport-neutral command containing partition, effective
user, actor, and reason. The PostgreSQL adapter locks the partition and then
the queue, changes `held`, and inserts an audit row in one transaction. An
absent partition or queue returns `NotFound`; a repeated desired state returns
`AlreadyInRequestedState` without another audit row. The audit schema gains an
optional effective-user column so a queue action names its target directly.

Holding or releasing a queue does not change FIFO positions, pending quotas,
job states, deficit, or current leases. A hold prevents later claims and
attempt starts from that queue; it does not revoke an already started provider
call. Release restores ordinary eligibility under the current fence, rate,
and deadline checks. No outbox event is emitted for this administrative action.

<a id="decision-0049-consequences"></a>
### Consequences

Operators can pause and resume a single FIFO with a durable audit trail.
Applications still need their own authorization and management API. Job
quarantine and release at the tail remain optional enhancements. Retention and
payload cleanup are required planned work under
[0083](#decision-0083).

Related: [active design](../0002-wdrr-scheduler-design.md),
[milestone plan](../0003-implementation-plan.md), and
[fenced ring preparation](postgres.md#decision-0027).

<a id="decision-0050"></a>
## 0050 — Prompt cancellation before attempt start

Status: Accepted Milestone 4 implementation slice.

<a id="decision-0050-context"></a>
### Context

The application cancellation command previously marked every leased job for
recovery after lease expiry. A claim with no committed attempt marker has not
authorized a provider call. Keeping that reservation until expiry delays the
next FIFO head and consumes capacity unnecessarily.

<a id="decision-0050-decision"></a>
### Decision

Under the existing global capacity, partition, queue, and job locks, the
command checks the durable attempt marker. A leased job with no marker is
terminalized immediately. The transaction clears its lease, releases its
in-flight and unstarted reservations, advances the FIFO head, decrements
pending quotas, and inserts the cancellation outbox event and audit row.
Repeated commands return the committed delivery ID without another update.
An outbox failure rolls back the entire transition.

The job lock serializes cancellation with attempt start. If attempt start
committed first, the command retains the existing durable request behavior;
the active lease and reservations remain until lease-safe recovery. An expired
legacy request on an unstarted lease remains eligible for the existing reaper.

<a id="decision-0050-consequences"></a>
### Consequences

An application can promptly cancel a claimed job before any provider call is
authorized. A worker holding the former claim observes a stale lease and does
not execute the handler. Started attempts retain the uncertainty and recovery
rules in [0040](#decision-0040) and
[0041](#decision-0041). A live worker can now
[acknowledge started cancellation](#decision-0051)
after a non-success handler result.

Related: [active design](../0002-wdrr-scheduler-design.md) and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0051"></a>
## 0051 — Started cancellation acknowledgement

Status: Accepted Milestone 4 implementation slice.

<a id="decision-0051-context"></a>
### Context

A cancellation request made after attempt start preserves the worker lease.
Previously, even after the handler returned a retryable or terminal failure,
the request waited for lease expiry before the cancellation reaper could
advance the FIFO. A confirmed provider success must remain visible as success.

<a id="decision-0051-decision"></a>
### Decision

The current started worker may acknowledge a requested cancellation with its
lease token, worker identity, and attempt number. The PostgreSQL adapter
rechecks the request under the established capacity, partition, queue, and job
locks. It atomically marks the job `cancelled`, releases the in-flight and
pending reservations, advances the FIFO, and writes one bounded application
event and audit row. Duplicate acknowledgement returns the committed delivery
ID. A stale or expired lease cannot acknowledge; the existing reaper remains
the fallback. The application event must explain external-result uncertainty.

When the handler returns a retryable or terminal failure and a cancellation
request won the race, the worker acknowledges it promptly. When the handler
confirms success, the success transition wins and clears the request flag;
the earlier request remains in audit history. A timed-out handler has an
uncertain result and leaves the lease for recovery.

<a id="decision-0051-consequences"></a>
### Consequences

Cancellation no longer waits for lease expiry after a live worker has
finished with a non-success result. The worker cannot claim that an external
call was undone. Event bodies and classification remain application owned.

Related: [active design](../0002-wdrr-scheduler-design.md),
[application cancellation](#decision-0040),
[leased recovery](#decision-0041), and
[worker execution](runtime.md#decision-0044).

<a id="decision-0054"></a>
## 0054 — Shutdown after a fenced claim

Status: Accepted implementation slice.

<a id="decision-0054-context"></a>
### Context

The [sequential partition runner](runtime.md#decision-0046) checks
its shutdown signal before dispatch. Dispatch may then commit an unstarted
claim while shutdown is requested. Starting the handler after that request
extends shutdown even though the job has not begun external work.

<a id="decision-0054-decision"></a>
### Decision

After dispatch returns a claim, the runner checks the shutdown signal again.
When shutdown is observed, it calls the fenced
[prestart decline](postgres.md#decision-0030) adapter for that claim and exits
without starting the worker. A successful decline releases the unstarted
reservation and refunds eligible WDRR credit. Stale leases and claims already
affected by cancellation retain their existing fenced lifecycle paths.

An error from decline stops the runner with a worker error. The durable lease
then remains subject to bounded expiry recovery. A timed-out dispatch still
has an uncertain claim outcome and uses its existing recovery path. The runner
continues to wait for a worker whose attempt has already started; its handler
call remains bounded by the configured handler timeout.

<a id="decision-0054-consequences"></a>
### Consequences

Shutdown observed between a returned claim and worker execution avoids a new
provider call. A request arriving after the second signal check can still
race with attempt start. Applications must configure database call timeouts
for a bounded shutdown wait during decline.

This changes orchestration only. PostgreSQL remains authoritative for lease,
reservation, cancellation, and credit transitions.

<a id="decision-0059"></a>
## 0059 — Application and partition expiry

Status: Accepted Milestone 4 implementation slice.

<a id="decision-0059-context"></a>
### Context

The global unleased-job expiry reaper enforces business deadlines. Applications
also need to target one stable job ID and perform bounded cleanup within one
fairness partition, with caller identity in the audit history.

<a id="decision-0059-decision"></a>
### Decision

`JobExpiryRepository` accepts a job ID, authorized actor, reason, application
expiry event, and outbox size limit. `PostgresExpiryRepository` implements it
using the existing global-capacity, partition, queue, and job lock order.
Immutable identity discovered before the transaction is revalidated after locks.

The command expires only `pending` or `retry_wait` work whose persisted deadline
has passed according to PostgreSQL time. It cannot shorten the business deadline.
Leased jobs return `Leased`, including expired and unstarted leases; the existing
lease-safe recovery adapters retain responsibility for them. An early job returns
`NotDue`, another terminal outcome returns `AlreadyTerminal`, and an unknown ID
returns `NotFound`.

Expiry uses the same transaction as the global reaper: state, FIFO head, all
pending counters, deterministic outbox delivery, and audit commit together.
A repeat returns `AlreadyExpired` with the original stored delivery and version,
even if the caller changes its event or reduces its body limit. Concurrent
commands and reapers release quota and emit the event once. Audit records use
the supplied actor and reason; global reaper records keep their existing actor.

`PartitionExpiryRepository` accepts a partition key, authorized actor, reason,
and positive `u16` candidate limit. Discovery orders due unleased jobs by deadline
then job ID within that exact partition. A forward partial index on
`(namespace, tenant, provider, expires_at, job_id)` supports that lookup.
Discovery uses `statement_timestamp()` as a stable database-time cutoff so it
can become an index range bound; each candidate's transaction rechecks the
current deadline using `clock_timestamp()` after acquiring locks.

Each discovered candidate commits independently. The returned batch contains
only jobs expired by that pass. Concurrently changed candidates are skipped;
a missing or empty partition returns an empty batch. An error can follow earlier
committed expiries. Callers repeat the pass after errors or to continue draining
backlog. Empty results say nothing about leased work, and neither port changes
provider or user start-rate slots or leased reservations.

<a id="decision-0059-consequences"></a>
### Consequences

Applications can request audited deadline enforcement without a global scan or
raw state changes. The application supplies authorization and opaque event bodies;
no management router or transport is bundled. Discovery bounds candidate count,
not lock wait time. The added index increases write and storage cost. Synthetic
query plans validate lookup shape, not production latency or throughput.
Quarantine/release remains optional. Retention policy and safe payload/history
cleanup are required planned work under
[0083](#decision-0083).

Related: [unleased expiry](#decision-0036),
[leased expiry](#decision-0039),
[active design](../0002-wdrr-scheduler-design.md), and
[milestone plan](../0003-implementation-plan.md).

<a id="decision-0081"></a>
## 0081 — Application timeouts and the handler execution budget

Status: Implemented naming and application-ownership clarification.
Amends [0010](contracts.md#decision-0010),
[0018](contracts.md#decision-0018), and
[0044](runtime.md#decision-0044).

<a id="decision-0081-context"></a>
### Context

The application owns provider execution through `JobHandler`, but the scheduler's
`ExecutionTiming::request_timeout` name suggests ownership of provider HTTP/SDK
timeouts. The existing worker actually wraps the entire handler future. The
provider-timeout recovery drill also describes a stalled handler as if it were
an application-reported transport timeout. These are separate events.

<a id="decision-0081-decision"></a>
### Decision

Applications configure their provider-client timeouts, interpret transport errors
and external uncertainty, manage provider idempotency, and return `Succeeded`,
`Retryable`, or `TerminalFailure`. The scheduler receives only this generic
outcome and enforces durable lease, retry-budget, deadline, cancellation, rate,
and FIFO rules. It does not inspect or classify a provider timeout.

Rename the outer execution budget to `handler_timeout` throughout core, durable
claim budget calculations, worker, tests, and current documentation:

- `ExecutionTiming::handler_timeout()` replaces `request_timeout()`.
- `ExecutionTimingError::HandlerTimeoutNotBelowLease` replaces
  `RequestTimeoutNotBelowLease`; validation messages use handler terminology.
- `ExecutionTiming::new` retains its positional arguments and timing rules.
  Handoff plus handler budget plus safety margin must still fit the lease,
  preserving conservative PostgreSQL microsecond normalization.
- The worker still applies the outer timeout to `JobHandler::execute`. Exhaustion
  returns `HandlerTimedOut` and leaves the started lease/reservation for safe
  recovery, without guessing an external result. This also handles non-provider
  application code that never returns. Dropping a future does not prove external
  work stopped; a Tokio timeout cannot preempt blocking/non-yielding code.

An application that wants to report its own provider timeout should return a
chosen generic outcome before its outer handler budget expires. Its own timeout
may be shorter than the handler budget, which remains below the lease duration.
The scheduler then follows the ordinary fenced success/failure/retry path. A
reported retryable result alone never authorizes a durable retry.

This is an explicit pre-release Rust source change: callers update the accessor
and error variant. Do not retain a misleading provider/request alias. Serialized
HTTP contracts, metrics, database columns (including the already generic
`start_budget_us`), persisted values, scheduling algorithms, and runtime timing
semantics remain unchanged. No migration or new dependency is required.

<a id="decision-0081-acceptance-checklist"></a>
### Acceptance checklist

- Rename core field/parameter/accessor, validation variant/messages, callers,
  and Rust public API checks; retain argument order and all timing inequalities.
- Verify application-owned timeout results can choose retryable or terminal
  classification and complete through normal fenced transitions before the
  outer handler budget expires.
- Retain the outer-exhaustion test/drill proving uncertain work remains leased
  until safe recovery; describe it as handler-budget exhaustion, not provider
  timeout detection.
- Update relevant guides, active design, predecessor pointers, runbooks, and
  source migration guidance. Keep actual application/management HTTP request
  timeouts distinct. Relevant core, PostgreSQL handoff/claim/start, runtime, and
  recovery-drill tests pass; record verification separately in milestone progress.

<a id="decision-0081-consequences"></a>
### Consequences

Applications own provider-specific policy while generic execution safety remains
in the scheduler. A handled transport timeout can resolve promptly through a
reported outcome; a missing handler result remains a lease-recovery concern.

<a id="decision-0081-implementation-evidence"></a>
### Implementation evidence

The renamed accessor and validation variant are used throughout core, claim
budget calculations, worker, and public API tests. No deprecated alias or schema
migration was added. PostgreSQL still persists the same generic start budget.
Two real PostgreSQL worker tests verify application-caught timeouts independently
choose retryable and terminal outcomes, release reservations through normal
fenced transitions, and preserve/advance FIFO appropriately. Existing handler
budget exhaustion retains the uncertain started lease and safe recovery path.
All 97 core tests and 28 affected PostgreSQL/runtime/drill tests passed, with no
failures or ignored tests, plus workspace compilation, Clippy, formatting,
doctests, generated-artifact checks, and changed Markdown link checks. HTTP
contracts and live workflow artifacts are unchanged.

<a id="decision-0082"></a>
## 0082 — Optional quarantine and retention enhancements

Status: Amended by [0083](#decision-0083).
The retention/cleanup deferral below is superseded; retention is required planned
work. The quarantine/successor-release deferral remains in effect.
Amends [0001](../0001-architecture-decisions.md),
[0002](../0002-wdrr-scheduler-design.md), and
[0003](../0003-implementation-plan.md).

<a id="decision-0082-context"></a>
### Context

The baseline design and roadmap treated job-sideline quarantine, release through
a linked successor, and retention/payload-scrubbing automation as required
lifecycle work. The current product scope does not require these capabilities.
Their absence should not be reported as a production-readiness blocker or an
unfinished mandatory Milestone 4 outcome.

<a id="decision-0082-decision"></a>
### Decision

Defer individual-job quarantine/sideline, successor release, retention automation,
terminal/audit/payload cleanup, and payload scrubbing as optional enhancements.
Implement them only when an application or operational requirement justifies the
scope. They are excluded from current milestone acceptance, release gates,
mandatory benchmark scenarios, and completion estimates. No retention defaults
or cleanup implementation are prerequisites for the present scheduler scope.

Supported cancellation, business-deadline expiry, lease-safe recovery, queue
hold/release, FIFO, quotas, fencing, audit, and transactional outbox behavior
retain their existing requirements. Business-deadline expiry controls whether
active work may execute; it is distinct from optional retention/deletion of
stored history or payloads. Existing queue hold/release is an implemented
independent control, not the deferred job-sideline feature.

This decision changes documentation and planning only. Reserved schema states
and existing records remain intact. It adds no deletion, TTL, scrubbing,
quarantine command, or new data-handling obligation to the library. Applications
retain ownership of their own business-data retention and storage provisioning.
Existing job-ID idempotency and outbox delivery contracts are unchanged; deferral
does not authorize purging deduplication records, active/leased jobs, or unpublished
events. No supported API may raw-delete active or leased work.

The previously described sideline/release and cleanup design is conditional
future guidance. If the enhancement is later selected, review its requirements
then, including audit, retention safety, lease uncertainty, capacity, outbox,
deduplication, and successor-at-tail FIFO semantics. Its implementation will need
its own acceptance checklist and tests; those are not required today.

<a id="decision-0082-acceptance-checklist"></a>
### Acceptance checklist

- Baseline, active design, roadmap, and agent guides identify these capabilities
  as optional and exclude them from present milestone/release gates.
- Retain supported lifecycle and queue controls, application ownership, and
  existing durability/deletion constraints without implying optional APIs exist.
- Keep future enhancement ideas discoverable separately from required work.
- Verify changed documentation links and diffs; no runtime or schema changes and
  no unrelated Rust test run are needed for this documentation-only decision.

<a id="decision-0082-consequences"></a>
### Consequences

Project status should prioritize remaining scope and production validation,
such as workload/SLO decisions, deployment/failover/load evidence, and any
explicitly required administration. Quarantine and retention can be added later
when needed without holding up the current scheduler's acceptance.

<a id="decision-0083"></a>
## 0083 — Required retention, optional quarantine

Status: Accepted scope correction; effective immediately.
Amends [0082](#decision-0082) and supersedes its
retention/cleanup deferral. Its quarantine/successor-release deferral remains.

<a id="decision-0083-context"></a>
### Context

Decision 0082 grouped job quarantine and storage cleanup as optional enhancements.
The clarified requirement distinguishes them: retention and cleanup are necessary
scheduler maintenance; individual-job quarantine is not needed in current scope.

<a id="decision-0083-decision"></a>
### Decision

Restore configurable retention and safe cleanup/scrubbing as required planned
work. It covers eligible terminal job data/payloads and published outbox history,
with explicit treatment of audit/history records according to application policy.
Different data classes may have different retention windows, including keeping
some metadata indefinitely. Required retention support does not mean deleting
every data class on one fixed TTL.

Keep job quarantine/sideline and linked successor-at-tail release as optional
future enhancements, only if needed. Existing queue hold/release remains an
independent implemented control and does not depend on job quarantine.

Plan retention policies and bounded maintenance in Milestones 0/4 and validate
their storage impact and safety in load/cutover acceptance. Before implementation,
define eligible states, retention windows, batch limits, audit/archive behavior,
foreign-key/outbox-history handling, and the required idempotency horizon.
Applications own their business-data policies and supply configuration; no
numeric defaults, cleanup API, or deletion algorithm is selected here.

Cleanup must preserve active/leased work, unpublished delivery intent, and
records still required for idempotency, publication, audit, or application
reconciliation. Removing a terminal job ID must not silently permit duplicate
admission within the promised deduplication horizon. Physical deletion, payload
scrubbing, and archived/minimal metadata require an explicit design appropriate
to those guarantees. Keep cleanup bounded and off the scheduling hot path.
Business-deadline expiry remains the supported active lifecycle transition;
retention is separate storage maintenance after work is no longer active.

This is a planning/documentation correction only. Retention is required but
unimplemented; no deletion, TTL, migration, quarantine operation, or runtime
behavior is added. Existing stored records and durability contracts are unchanged.

<a id="decision-0083-acceptance-checklist"></a>
### Acceptance checklist

- Baseline, active design, roadmap, and agent guides distinguish required
  retention/cleanup from optional job quarantine/successor release.
- Required work includes policy decisions, bounded maintenance, and safety tests;
  quarantine implementation/tests remain outside current acceptance.
- Preserve existing queue controls and scheduling/durability contracts without
  presenting planned cleanup as available today.
- Verify changed Markdown links/diffs and record the scope correction separately
  in milestone progress. No unrelated Rust tests are needed for docs-only changes.

<a id="decision-0083-consequences"></a>
### Consequences

Project status must report retention/cleanup as required remaining work and
quarantine as an optional enhancement. Storage maintenance can be designed and
implemented independently of job quarantine.

<a id="decision-0084"></a>
## 0084 — Bounded payload retention

Status: Implemented bounded payload-scrubbing capability.
Amends the direct payload comparison rule in [0021](postgres.md#decision-0021)
for scrubbed terminal jobs. Implements the required maintenance policy in
[0083](#decision-0083).

<a id="decision-0084-decision"></a>
### Decision

Provide opt-in global storage maintenance through a core port, a PostgreSQL
adapter, and a stoppable runtime runner. Applications own database-wide policy,
actor/reason identity, authorization, pool sizing, hosting, and scheduling.
There is no HTTP extension or default TTL. Each data class can be disabled
(indefinite retention), or configured with a positive whole-microsecond window
up to 36,500 days. Each pass examines at most 1–100 candidates of one class.

| Data class | Age anchor and eligibility | Maintenance |
| --- | --- | --- |
| Job payload bytes/reference | Terminal transition time; succeeded/failed/expired/cancelled, no lease, no unpublished outbox intent | Store SHA-256 of original content, clear bytes/reference, retain kind/version and job metadata |
| Published outbox body | Durable published_at; no live publication claim; parent job terminal and unleased | Clear body to empty bytes with an explicit scrub timestamp; retain delivery metadata |
| Job identity, lifecycle/correlation, FIFO metadata, payload digest | Indefinite | Retain |
| Delivery identity, transition/publication metadata | Indefinite | Retain |
| Audit, queue/rate/policy state | Indefinite | Retain |

This is payload cleanup, not physical row deletion or complete personal-data
erasure. Applications needing shorter metadata retention or archival require a
separate design. External payload references are removed locally; referenced
business objects remain application owned. Database backups, WAL, replicas,
MVCC dead tuples and filesystem erasure are outside the scrub guarantee.

Terminal time is captured by a database trigger, including legacy lifecycle
writers. Existing terminal rows receive migration time conservatively rather
than an invented historical completion time. Sidelined work is excluded. A
scrubbed job cannot become active again. Published bodies cannot be scrubbed
before publication or while their parent is active/leased. Empty original
content remains distinguishable from scrubbed content through timestamps.

Admission compares unscrubbed payloads directly as before. After scrubbing,
kind/version remain exact and content is compared by SHA-256 (UTF-8 for
references). Other immutable fields and normalized deadlines remain exact.
This explicitly changes the byte-equality guarantee after retention to a
cryptographic collision-resistance assumption. Digests can disclose equality
and permit guessing of low-entropy content; they are retained sensitive metadata,
not anonymization. Job IDs remain reserved indefinitely, including after the
payload window. Identical retries return AlreadyPresent; conflicts do not
allocate sequence or quota. Older admission binaries conservatively reject
scrubbed retries; upgrade admission readers before enabling maintenance.

Retained delivery rows preserve repeated completion/cancellation/expiry results
and delivery-history inspection. No lifecycle event or counter/rate/credit update
is caused by cleanup. Each changed record receives a transactional audit with
actor/reason, job scope, class, configured window, and removed content size;
no-op or skipped records add no audit. Audit failure rolls back the whole pass.

<a id="decision-0084-bounded-traversal-and-concurrency"></a>
### Bounded traversal and concurrency

Select a timestamp/ID keyset prefix before checking blockers or acquiring locks.
Return examined, scrubbed and skipped counts, removed content bytes and a
continuation hint when the prefix is full. Counts describe this pass only.
Continuation may lead to an empty page. Skipped/unpublished/locked prefixes must
not starve later candidates: follow continuation and restart from the beginning
when exhausted. New/changed membership can require another sweep.

Each pass uses one transaction and database time. Candidate rows are locked
individually with SKIP LOCKED and revalidated after locking. Cleanup takes only
the terminal job or published delivery lock and appends audit; it never acquires
partition, queue, rate, or capacity locks afterward. This narrow exception to
writer lock order changes no scheduling membership and cannot create a lock
cycle with ordinary lifecycle writers. An indexed unpublished-intent probe
protects job payloads. Supported lifecycle writers never append new transitions
to terminal jobs. No external I/O occurs inside maintenance transactions.

The runtime alternates enabled classes, retaining independent in-memory cursors.
It delays between every bounded pass, including full passes. Shutdown is observed
between passes and during delays. A pass timeout drops the future; an uncertain
commit is resolved safely by replay, with no claim of exact returned totals.
Restart loses cursors and safely starts another sweep. Database statement/lock
budgets and vacuum/storage impact still need deployment/load validation.

Operator guidance: [payload retention](../operations/retention.md).

<a id="decision-0084-acceptance-checklist"></a>
### Acceptance checklist

- [x] Public policy, limits, cursor, command, report and object-safe port.
- [x] Forward migration: upgrade/backfill, replay, catalog/constraint checks.
- [x] Bounded PostgreSQL passes, locked eligibility checks, atomic audit.
- [x] Admission retries/conflicts after inline/reference scrubbing.
- [x] Preserve active/leased jobs, unpublished/claimed events, FIFO, counters,
      credit, rates, history and repeated lifecycle results.
- [x] Concurrent passes, locked-prefix continuation, rollback and repeat safety.
- [x] Stoppable, delayed, timeout-bounded runtime with independent cursors.
- [x] Operator wiring/limitations and verified milestone evidence.

Physical deletion, audit pruning, metadata archival, quarantine and sharding are
outside this capability. Representative retention-under-load validation remains
part of Milestone 7; fixture results do not establish production SLOs.

Synthetic [candidate plans](../../crates/wdrr-scheduler-postgres/benchmarks/retention_plans.md)
confirm timestamp/ID index bounds for deep generic-plan pages; fixture safety and
plan evidence do not replace representative maintenance load validation.

<a id="decision-0084-concurrent-load-validation-extension"></a>
### Concurrent load validation extension

Extend this branch with a reproducible synthetic PostgreSQL comparison using the
same configured admission/cancellation/publication workload with maintenance off
and on. History size, new-job count, producer lanes, payload size and maintenance
candidate budget are explicit bounded fixture inputs. Keep the small default
profile in the ignored PostgreSQL suite; larger profiles are opt-in commands.
There are no new production defaults or scheduler semantics.

- [x] Run real admission, cancellation and outbox dispatch concurrently with
      bounded maintenance over retained history.
- [x] Compare measured operation latency distributions with an unchanged workload;
      separate setup, concurrent maintenance and final cleanup measurements.
- [x] Verify final FIFO/counters, active/leased/unpublished/live-claim protection,
      admission deduplication, stable lifecycle/delivery history and atomic audits.
- [x] Report content removed and database storage/WAL observations with explicit
      limitations; do not treat scrubbing as immediate physical space reclamation.
- [x] Record reproducible small and larger synthetic profiles and remaining
      deployment/SLO, contention, vacuum and representative-workload gaps.


The [implemented comparison and captured profiles](../../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md)
exercise real adapters with small and larger synthetic loads. Their invariant
checks and numeric observations do not close representative-workload, latency
SLO, long-running vacuum/storage or deployment acceptance.

<a id="decision-0084-extended-realism-contention-and-restart-validation"></a>
### Extended realism, contention and restart validation

Keep this extension test-only and bounded. No production policy, schema, HTTP or
repository behavior changes are selected.

- [x] Add deterministic low/high/mixed-entropy content, repeated trials with
      alternating off/on order, configurable producer pacing and a bounded
      post-cleanup observation interval for dead-tuple/autovacuum statistics.
- [x] Observe actual SQLx acquisition events separately from total operation
      latency. Report bounded PostgreSQL lock-wait sampling independently, with
      missed-sample and lower-bound limitations; verify the instrumentation using
      deliberately held pool capacity and a database row lock.
- [x] Interrupt an in-flight maintenance transaction after its content update and
      before audit, while real admission/cancellation/publication make progress.
      Verify rollback, restart with fresh cursors, and prove final convergence,
      intact delivery intent and no duplicate audit.
- [x] Capture repeated entropy profiles and a longer observation run. Document
      statistics lag, sampling overhead, shared-host variability and the absence
      of production SLO or physical-erasure conclusions.


[Extended captures and measurement boundaries](../../crates/wdrr-scheduler-postgres/benchmarks/retention_load.md#extended-validation-captures)
record repeated low/high-entropy trials, mixed-entropy settling with observed
autovacuum, calibrated acquisition/lock observations and an interrupted-task
restart. Test-only tracing collects numeric SQLx acquisition events; PostgreSQL
wait sampling reports observed lower bounds and truncation, never exact totals.
OS-process crashes, database failover, continuous deployment churn, exact per-query
wait attribution and production SLO/erase acceptance remain separate.

<a id="decision-0089"></a>
## 0089 — Bounded jittered retry backoff

Status: Implemented core policy and opt-in live-worker adapter.

<a id="decision-0089-context"></a>
### Context

The attempt budget and durable live retry transition exist, but applications
currently implement every delay algorithm through `WorkerDecisions`. Milestone 4
requires bounded jittered backoff. A reusable algorithm must not choose deployment
defaults, classify provider failures, supply hidden randomness or override durable
lease, cancellation, FIFO and business-deadline checks.

<a id="decision-0089-decision"></a>
### Decision

Add a pure `RetryBackoff` to core with explicit positive initial and maximum
ceilings. Reject an initial duration above the maximum. Round both ceilings up
to whole microseconds and refuse values outside PostgreSQL's positive signed
BIGINT microsecond range. No defaults are selected.

After started attempt `n` (one based), the ceiling is
`min(maximum, initial * 2^(n-1))`, computed without overflow or an attempt-sized
loop. Equal jitter chooses a whole-microsecond delay between the ceiling's rounded
up half and its full value, inclusive. The caller supplies a `u64` fraction:
zero selects the lower endpoint and `u64::MAX` the upper endpoint, with integer
interpolation between them. This is a deterministic transform, not a random
number generator or a promise of uniform discrete samples. Applications supply
fresh appropriate samples; fixed samples are useful for reproducible tests.
The minimum delay is one microsecond, including for a one-microsecond ceiling.

Add an opt-in runtime `BackoffDecisions` adapter around existing
`WorkerDecisions`. Delegate event construction unchanged and replace only the
retry-delay callback with the validated policy and a caller-owned synchronous
`RetryJitterSource`. The source must be quick, nonblocking and thread safe. It
receives no job/payload/identity and must not panic. The adapter does not change
existing worker constructors or callbacks unless explicitly selected.

The worker still requests delay only for a reported retryable result with
remaining attempt budget. PostgreSQL decides whether that delay fits the current
business deadline and whether the lease/cancellation state permits retry.
Recovery runner batch delays remain explicit application inputs; this adapter
applies to live worker retries, not an invented per-job recovery policy.

<a id="decision-0089-acceptance-checklist"></a>
### Acceptance checklist

- [x] Public core tests cover validation/rounding, jitter endpoints, capped growth,
  one-microsecond delays, large attempt numbers and overflow boundaries.
- [x] Runtime adapter tests verify event delegation and source usage without
  replacing application failure classification or durable retry checks.
- [x] Real PostgreSQL worker tests verify jitter endpoints reach the durable
  readiness transition with FIFO, attempts, reservations and no terminal outbox.
- [x] Existing worker cancellation, exhausted budget and deadline behavior remain
  covered; core stays free of randomness, clocks, SQL and async dependencies.
- [x] Update application wiring guidance and milestone evidence separately.

<a id="decision-0089-consequences"></a>
### Consequences

Applications can compose a supported delay policy instead of duplicating its
arithmetic. Numeric values and jitter distribution remain application decisions.
This does not implement transaction-deadlock retry, provider timeouts, automatic
terminal replay, quarantine or new HTTP policy controls.

<a id="decision-0116"></a>
## 0116 — Order outbox claims by next eligibility

Accepted. Amends the claim ordering in [0035](#decision-0035).
A failed event can regain first place every time a sequential runner wakes
if its lease expires during the retry delay. Order eligible unpublished
rows by claim expiry when present, otherwise creation time, then delivery ID.
The claim itself moves a failed or timed-out delivery behind rows already
waiting. PostgreSQL preserves that order across restarts. Management pages
retain creation order and the original cursor format.

Acceptance requires progress when retry delay equals the lease, recovery
after an interrupted publisher, generation-fenced acknowledgement, stable
delivery IDs and indexed discovery with a large prefix of live claims.
