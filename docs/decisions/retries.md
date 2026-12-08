# Transaction conflict retries

These records preserve the reasoning and status of the original numbered decisions.
Read the [active design](../0002-wdrr-scheduler-design.md) for the current contract;
later decisions may amend earlier records. [Decision index](README.md).

## Records

- [0090 — Bounded admission transaction-conflict retry](#decision-0090)
- [0091 — Fenced dispatch transaction-conflict retry](#decision-0091)
- [0092 — Worker handoff transaction-conflict retry](#decision-0092)
- [0093 — Worker outcome transaction-conflict retry](#decision-0093)
- [0095 — Application lifecycle transaction-conflict retry](#decision-0095)
- [0096 — Lifecycle recovery transaction-conflict retry](#decision-0096)
- [0097 — Publication and retention transaction-conflict retry](#decision-0097)
- [0098 — Queue and partition mode control transaction-conflict retry](#decision-0098)
- [0099 — Provider policy transaction-conflict retry](#decision-0099)
- [0100 — Retry-wake and provisioning transaction-conflict retry](#decision-0100)
- [0101 — Audited repair transaction-conflict retry](#decision-0101)

<a id="decision-0090"></a>
## 0090 — Bounded admission transaction-conflict retry

Status: Implemented explicit admission integration.

<a id="decision-0090-context"></a>
### Context

The roadmap requires bounded jitter for deadlocks/serialization conflicts.
Admission currently sanitizes all SQLx errors before distinguishing a PostgreSQL
transaction abort from an unavailable connection or an uncertain commit. Live
job backoff (0089) does not supply transaction retry.

<a id="decision-0090-decision"></a>
### Decision

Add an explicit PostgreSQL `TransactionRetryPolicy` with a positive total attempt
limit, validated core `RetryBackoff` ceilings and an application-owned thread-safe
`TransactionRetryJitter` source. No numeric defaults or RNG are installed. Sources
must be quick, nonblocking and nonpanicking. PostgreSQL adapters retain ownership
of operation semantics; the policy alone grants no permission to replay work.

Start with `PostgresAdmissionRepository::with_transaction_retry(pool, policy)`.
The existing `new(pool)` retains its one-attempt behavior. Preserve the original
`NewJob` identity/input and re-run the entire admission transaction from its
normal lock order and database-time checks. Preserve raw SQLx failures privately
until the outer adapter decides whether retry is allowed, then return the existing
sanitized public errors. Never expose database error text, SQL or credentials.

Only PostgreSQL database errors whose SQLSTATE is exactly `40001`
(serialization failure) or `40P01` (deadlock detected) qualify. These errors state
that the transaction aborted, including when received from commit. Drop that
transaction before sampling/waiting and start a fresh transaction. Do not retry
connection/protocol/timeouts, integrity violations, generic unavailable errors,
application policy refusals or unknown commit outcomes. The last failed attempt
returns the existing unavailable error without another sample or delay. Total
attempt count includes the first transaction; a limit of one disables retry.

Use the number of the just-failed transaction as the one-based backoff attempt.
Applications may bound the whole operation with their existing future/timeouts.
Dropping admission during backoff starts no later attempt. Successful admission
or same-input replay must allocate/charge only once; conflicting input remains a
conflict. No handler, event publisher or cache call occurs in the retry loop.

<a id="decision-0090-acceptance-checklist"></a>
### Acceptance checklist

- [x] Private error classification preserves only the two known-abort SQLSTATEs;
  public admission error variants/codes and `new(pool)` behavior remain stable.
- [x] Configured admission retries, then commits once with exact FIFO/counters;
  same-input repeat and conflicting input retain their existing semantics.
- [x] Exhaustion and nonretryable errors leave no partial quota/sequence/job
  changes and consume no unnecessary jitter samples.
- [x] PostgreSQL tests distinguish injected SQLSTATE coverage from actual
  engine-generated serialization/deadlock coverage; do not claim network or
  unknown-commit recovery from either fixture.
- [x] Verify deadline/policy revalidation and cancellation during backoff;
  update guides, requirement inventory and separate milestone evidence.

<a id="decision-0090-consequences"></a>
### Consequences

This is the first adapter integration, not completion of transaction retry across
all durable writers. Decision [0091](#decision-0091) now
adds coordinator, preparation and claim integration;
[0092](#decision-0092) adds attempt start, decline and
renewal; [0093](#decision-0093) adds terminal completion
and live job retry. Other lifecycle, control, maintenance and publication paths
still need their own semantic audit and integration tests before adoption.
No schema or HTTP contract changes. Explicit opt-in keeps existing applications
from receiving unconfigured latency or new implicit operation attempts.

<a id="decision-0091"></a>
## 0091 — Fenced dispatch transaction-conflict retry

Status: Implemented coordinator, preparation and claim integration.

<a id="decision-0091-context"></a>
### Context

Decision 0090 implements known-abort admission retries. The serialized dispatch
path also spans coordinator acquisition/renewal, bounded ring preparation and a
fenced claim transaction. These adapters currently discard SQLSTATE before a
caller can distinguish a known transaction abort from an uncertain result.

<a id="decision-0091-decision"></a>
### Decision

Reuse the explicit `TransactionRetryPolicy` through additive
`with_transaction_retry(pool, policy)` constructors on PostgreSQL coordinator,
ring preparation and claim repositories. Existing `new(pool)` remains one
attempt. Share the private retry loop/classifier with admission, preserving
public error enums and their sanitized display. Retry only exact PostgreSQL
`40001` and `40P01`; never retry a domain refusal, successful blocked/stale outcome,
connection/protocol/timeout error, or unknown commit result.

Each operation repeats its entire aborted transaction with the original inputs:

- Coordinator acquisition recomputes current owner, expiry and fence under its
  row lock. Renewal retains the requested owner/fence and may return no lease
  if they expire or lose authority during backoff. Aborted writes mint no fence.
- Ring preparation retains owner/fence and visit budget, then reloads cursor,
  queues, credit and database time. A rolled-back visit adds no durable credit;
  committed progress by another writer is revalidated, never overwritten from
  a process-local snapshot. An expired fence returns the normal stale outcome.
- Claim retains candidate, ready-worker identity, globally unique lease token,
  timing and handoff bounds. This token may be reused **only inside this known-
  abort loop**, since the rejected transaction did not commit a lease. After an
  unavailable/uncertain result escapes, callers still use a fresh token for a
  new dispatch. A retry cannot prepare a replacement head or bypass a changed
  candidate, fence, mode, rate, deadline or capacity. Duplicate-token constraints
  retain the specific nonretryable public error.

Drop the aborted transaction before sampling/waiting; total attempts include the
first, and exhaustion adds no extra sample. An enclosing dispatch timeout covers
internal waits. No provider call, attempt marker or start-rate charge occurs in
these loops. Admission behavior remains unchanged by the shared implementation.

<a id="decision-0091-acceptance-checklist"></a>
### Acceptance checklist

- [x] Shared-loop refactor preserves all admission retry behavior.
- [x] Coordinator abort/retry/exhaustion preserves exact committed fence/owner;
  renewal revalidates authority after backoff.
- [x] Preparation abort/retry/exhaustion preserves bounded credit, funded phase,
  cursor and turn; no extra durable quantum is earned by aborted visits.
- [x] Claim abort/retry/exhaustion preserves one debit/reservation/lease and the
  original token; stale authority/candidate and duplicate tokens do not retry.
- [x] Nonretryable errors and legacy construction remain one attempt; drop or
  timeout during backoff leaves only the pre-operation durable state.
- [x] Run focused PostgreSQL regressions and durable runtime dispatch/pool checks;
  document injected SQLSTATE versus engine-generated conflict evidence precisely.

<a id="decision-0091-consequences"></a>
### Consequences

This extends transaction retry to the dispatch authority path. Decision
[0092](#decision-0092) subsequently adds attempt start,
decline and renewal; [0093](#decision-0093) adds terminal
completion and live job retry. Other lifecycle reapers, controls, publication and
retention remain separate integrations in the requirement inventory.
No schema, core port, runtime constructor or HTTP contract changes are required.

<a id="decision-0092"></a>
## 0092 — Worker handoff transaction-conflict retry

Status: Implemented attempt-start, decline and renewal integration.

<a id="decision-0092-context"></a>
### Context

Admission and fenced dispatch now optionally retry known-abort SQLSTATEs through
one private loop (0090/0091). Worker attempt start, unstarted release and started
lease renewal still erase the distinction between a transaction abort and an
unknown result before an adapter can apply that policy.

<a id="decision-0092-decision"></a>
### Decision

Add `with_transaction_retry(pool, policy)` to PostgreSQL attempt-start, decline
and lease-renewal repositories. Reuse the explicit total-attempt/backoff/jitter
policy and exact `40001`/`40P01` classification. Existing constructors remain
single-attempt. Preserve public core errors and all successful/stale/blocked/no-op
outcomes. Drop the failed transaction before backoff; start a fresh transaction
with the original claim/attempt, token and requested renewal duration.

- Attempt start reloads partition, shared rate key, queue, job and database time
  under normal locks. Aborted marker/rate writes contribute no attempt or slot
  charge. Only a returned committed `StartedAttempt` authorizes the handler.
  An already-started outcome is not retried or treated as a new authorization.
  Handoff/lease/deadline budgets, cancellation, holds, modes and rates are checked
  again after every delay; they are not extended by retry.
- Decline revalidates the same unstarted token and reloads current bounded credit.
  Job release, reservation release, cost refund and any truncation audit remain
  atomic and once-only. A start/cancellation/release racing backoff retains its
  normal refusal/stale outcome. The shared reaper release method keeps its typed
  boundary; the existing reaper constructor does not silently enable retry or
  replay a batch containing earlier commits.
- Renewal revalidates the same started token/attempt and uses current database
  time and stored maximum lifetime/business deadline. An aborted extension does
  not extend the lease. Current-token completion or expiry racing backoff returns
  stale; it cannot resurrect work or grant a new lifetime.

Exhaustion samples no extra jitter. Domain refusals, successful no-ops,
connection/protocol/timeouts and unknown commits do not trigger automatic retry.
Applications may bound the entire operation with an outer timeout. The runtime
handler timeout starts after authorization and does not bound database retry. Dropping a future
during backoff starts no later transaction; durable lease-safe recovery remains.
No provider call, event publication or business result is replayed by these loops.

<a id="decision-0092-acceptance-checklist"></a>
### Acceptance checklist

- [x] Start abort/retry commits one marker, one attempt and both rate charges;
  repeat start is not another authorization. Exhaustion/legacy/nonretryable
  failures preserve the original unstarted lease and untouched rate state.
- [x] Start revalidates changed gates and expired handoff after backoff; dropped
  futures and exhausted storage errors never invoke the application handler.
- [x] Decline abort/retry releases/refunds once; exhausted writes roll back all
  fields/audit. A concurrent start or cancellation is revalidated after delay.
- [x] Renewal abort/retry stays within stored lifetime; rollback/exhaustion and
  concurrent completion/expiry preserve exact state and normal outcomes.
- [x] Run focused PostgreSQL and runtime worker/recovery/pool regressions,
  shared-loop admission coverage and workspace feature/build/doc checks.
- [x] Update guides/inventory and record verified milestone evidence separately;
  distinguish injected SQLSTATE coverage from real engine conflict drills.

<a id="decision-0092-consequences"></a>
### Consequences

This covers worker handoff operations. Decision
[0093](#decision-0093) adds terminal completion and live
job retry. Other lifecycle/reaper/control/publication/retention retry integrations
remain open. No schema, application handler, core port, runtime constructor or
HTTP contract changes.

<a id="decision-0093"></a>
## 0093 — Worker outcome transaction-conflict retry

Status: Implemented terminal and live retry integration.

<a id="decision-0093-context"></a>
### Context

Known-abort transaction retry now covers admission, dispatch and worker handoff.
Terminal completion and live retry scheduling still erase SQLSTATE before the
adapter can apply the same explicit policy. Repeating a database transition must
never repeat an application handler or invent a result after an unknown commit.

<a id="decision-0093-decision"></a>
### Decision

Add `with_transaction_retry(pool, policy)` to the PostgreSQL terminal completion
repository (including its success/failure aliases and started-cancellation port)
and live retry repository. Existing constructors remain single-attempt. Reuse
the exact known-abort `40001`/`40P01` classifier and bounded shared loop. Retain raw
SQLx errors privately through classification, then return existing sanitized
public errors and normal outcome mappings. Unknown commits, connection/protocol
failures, domain errors, stale/refused/no-op outcomes do not trigger retry.

Terminal transitions keep the original `StartedAttempt`, event body/type/version,
outbox limits and requested terminal state for every fresh transaction. Recheck
normal identity/token/attempt, FIFO/counters, cancellation and database-time rules.
Job state, FIFO, capacity, outbox and audit commit together once. Aborted writes
advance no durable lifecycle version or head. Matching same-outcome repeats use
the existing stored receipt path without another event or counter release.
Success retains precedence over requested cancellation; failure may instead
return CancellationRequested; acknowledgement requires a request. The existing
cancellation acknowledgement deadline semantics are unchanged.

Live retry keeps the original started attempt, job-attempt budget and positive
retry delay. Recompute readiness from fresh database time and that same delay;
do not reuse an aborted transaction's timestamp or resample application backoff.
Revalidate token, attempt count, cancellation, lease/business deadline and FIFO.
A committed retry retains the head and pending quotas, releases in-flight once,
advances version/audit once and creates no terminal outbox event. Competing terminal
completion or expiry during backoff retains the normal refusal/stale outcome.

Drop the failed transaction before sampling/waiting. Transaction attempts include
the first and exhaustion adds no extra jitter. Application operation budgets
bound these database waits; handler_timeout does not. Dropping during backoff
starts no later transaction. These loops neither call handlers/publishers nor
rebuild event bodies or application retry delays. They do not retry an entire
runtime worker after the application has already returned a result.

<a id="decision-0093-acceptance-checklist"></a>
### Acceptance checklist

- [x] Success, failure and requested cancellation retry commit one terminal
  version, FIFO advance, capacity release, audit and outbox; same-outcome replay
  returns the stored receipt without another transition.
- [x] Exhaustion/nonretryable/legacy/drop cases preserve all pre-operation state;
  cancellation/expiry or competing completion during backoff is revalidated.
- [x] Live retry abort/retry preserves FIFO/pending/rates and commits readiness,
  permit release and audit once; fresh database-time readiness and refusal races
  retain existing semantics.
- [x] Real runtime handlers run once even when their completion/retry transaction
  retries or exhausts; no result error authorizes a handler replay.
- [x] Run focused outcome/worker/unknown-response-loss and shared-loop regressions,
  workspace feature/build/doc checks and update guides/inventory/milestone evidence.

<a id="decision-0093-consequences"></a>
### Consequences

Application cancellation and per-candidate expiry now extend this pattern in
[0095](#decision-0095). Other reapers, controls,
publication and retention remain separate integrations. No schema, core port, application handler, runtime
constructor or HTTP contract changes. Injected SQLSTATE fixtures prove driver
classification and transactional invariants, not actual network/engine-deadlock
failure or deployment acceptance.

<a id="decision-0095"></a>
## 0095 — Application lifecycle transaction-conflict retry

Status: Implemented.

<a id="decision-0095-context"></a>
### Context

Decision 0093 covers worker results. Application cancellation and expiry still
return unavailable after a known transaction abort. Bounded expiry passes commit
one candidate at a time, so retrying the whole pass would repeat earlier work.

<a id="decision-0095-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to cancellation
and expiry repositories. Keep `new` single-attempt and reuse decision 0090's
bounded known-abort classifier (`40001` and `40P01` only). Preserve existing public
errors and outcomes. Unknown commit, connection failure, domain refusal and
successful no-op outcomes never authorize an automatic repeat.

Cancellation repeats identity discovery and the complete transaction with the
original command, scope, actor/reason, event and limits. Revalidate scope under
normal writer locks on each attempt. Pending/retry/unstarted cancellation commits
one FIFO/counter release, audit and outbox intent; started work receives one
request, without releasing its lease. A start or terminal transition during
backoff must change the result through the ordinary locked rules.

Expiry retries only one candidate transaction, retaining discovered identity,
actor/reason, event and limits. Recheck identity, state and fresh database time
under normal locks. Single-job and scoped commands retain stored receipt replay;
partition and global passes keep bounded discovery and earlier candidate commits.
Do not restart discovery or the whole batch after a later candidate failure.
Discovery queries remain single-attempt. A competing cancellation/lease/expiry
is resolved by existing outcomes, without another outbox event or release.

Drop aborted transactions before sampling/waiting. Application operation budgets
bound retry waits; dropping a future during backoff starts no later transaction.
No handler, publisher or HTTP authorization is repeated inside these adapters.
No schema, core port or HTTP contract changes.

<a id="decision-0095-acceptance-checklist"></a>
### Acceptance checklist

- [x] Cancellation tests cover pending, unstarted and started work, exact rollback,
  bounded exhaustion, nonretryable/legacy/domain errors, scoped refusals and races.
- [x] Expiry tests cover scoped/single and bounded global/partition paths, exact
  rollback, receipt replay, fresh revalidation, and earlier batch commits retained
  after a later candidate exhausts.
- [x] Cancellation/expiry and recovery regressions, all-feature checks and guides
  record verified results. Load validation remains deferred under decision 0094.

<a id="decision-0095-consequences"></a>
### Consequences

Lifecycle recovery extends this pattern in
[0096](#decision-0096). Control, publication and
maintenance adapters remain separate integrations. Injected SQLSTATE tests establish classification and transactional
behavior, not real engine deadlock cycles or ambiguous network commits.

<a id="decision-0096"></a>
## 0096 — Lifecycle recovery transaction-conflict retry

Status: Implemented.

<a id="decision-0096-context"></a>
### Context

Decision 0095 retries individual application expiry transactions without replaying
bounded passes. Lifecycle recovery has the same partial-commit boundary, but its
handoff, started-retry and terminal adapters still use single-attempt construction.

<a id="decision-0096-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to handoff,
started-lease retry, exhausted-lease failure, insufficient-window failure, leased
deadline expiry and leased cancellation recovery. Preserve `new` as single-attempt.
Use the shared bounded known-abort classifier from 0090; raw SQL errors stay private
until classification. Domain errors, unavailable/unknown commits and successful
skips do not authorize retries.

Retry one discovered candidate transaction, never discovery or a whole pass.
Preserve original identity/token, retry policy/delay, reason, event and limits.
Drop the aborted transaction before sampling/waiting. Reload authoritative state
under normal writer locks and database time. Recheck lease/handoff expiry,
attempt marker/budget, business deadline, cancellation and FIFO on every attempt.
No retry can restore a replaced token or act on a different discovered job.
Earlier candidate commits remain committed when a later candidate exhausts.
Dropping during backoff starts no later transaction. Application operation budgets
must include database waits and backoff; recovery observations retain returned
batch semantics and cannot infer earlier unreturned commits after errors.

Handoff recovery composes the existing decline transaction with expired-only
checks; aborts earn no credit refund or permit release. Started retry preserves
FIFO/pending/rates, releases one permit, and computes readiness from fresh database
time plus the original delay. Terminal recovery shares one per-candidate loop
across four reasons. It advances FIFO/version and releases pending/lease counters
with one outbox intent/audit; unstarted deadline/cancellation also release the
unstarted reservation. Revalidate reason-specific gates after backoff rather than
switching to another terminal reason inside the same operation.

<a id="decision-0096-acceptance-checklist"></a>
### Acceptance checklist

- [x] Handoff and started retry cover known-abort success, exact rollback on
  exhaustion/nonretryable/legacy/drop, fresh readiness, token/cancellation/time
  revalidation and retained earlier batch commits.
- [x] All terminal reason constructors cover abort/retry, bounded exhaustion,
  nonretryable/legacy/domain refusal, unstarted reservation release, competing
  recovery/cancellation/token/deadline races and partial-batch retention.
- [x] Existing recovery and runtime regressions, shared retry checks, all-feature
  compilation/Clippy/docs, guides and inventory record verified acceptance.

<a id="decision-0096-consequences"></a>
### Consequences

No schema, core port, HTTP contract or automatic runtime policy changes. Publication and retention extend the retry pattern in
[0097](#decision-0097). Controls remain separate
retry integrations. Injected SQLSTATE
fixtures are not real engine deadlock cycles or ambiguous wire commits. Dedicated
load validation remains deferred under 0094.

<a id="decision-0097"></a>
## 0097 — Publication and retention transaction-conflict retry

Status: Implemented.

<a id="decision-0097-context"></a>
### Context

Decision 0096 completes lifecycle recovery retry integration. Outbox publication
and retention still return unavailable on known database aborts. Their retry
boundaries differ: publication includes external I/O between independent writes,
whereas a bounded retention pass commits all scrub/audit changes together.

<a id="decision-0097-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to
PostgresOutboxDispatcher and PostgresRetentionRepository. Preserve single-attempt
`new`. Reuse 0090's exact known-abort classifier and bounded loop; sanitize public
errors after classification. Domain errors, unknown commits, connection failures
and successful no-op/refusal outcomes never trigger automatic repetition.

Outbox claim and acknowledgement are independent single-statement implicit
transactions. Retry each statement separately, never dispatch_one or the publisher.
Claim retry uses fresh database time and reselects at most one currently claimable
row using the existing ordered SKIP LOCKED query. An aborted claim advances no
generation. Only a committed claim invokes the publisher, once in that dispatch.
Transport failure preserves the normal claimed-until-expiry behavior and skips
acknowledgement. Acknowledgement retains the original delivery ID and generation,
rechecking publication and live claim expiry on every attempt. A competing claim,
publication or expiry returns LeaseLost without another publish. Exhausted ack
retry returns Unavailable after the publisher ran; it cannot undo transport
acceptance. Future normal dispatches may redeliver that stable ID after expiry.
Dropping either backoff starts no later statement; a dropped ack leaves the
committed claim for ordinary expiry/recovery. No exactly-once promise is added.

Retention retries the entire bounded transaction, preserving original class,
window, limit, cursor and actor/reason. Each attempt takes fresh database time,
rediscovers a bounded prefix and revalidates blockers under existing narrow locks.
No scheduling writer locks or external I/O are added. Failed attempts leave no
scrub, digest or audit; the returned batch/cursor/counts describe only the final
committed attempt. A fresh pass can see different eligibility/locked candidates.
An unrelated committed scrub during backoff remains intact. Never turn these
atomic-pass semantics into per-record commits. Application operation/pass budgets
must cover database waits and backoff; total work is bounded by attempts × limit.

<a id="decision-0097-acceptance-checklist"></a>
### Acceptance checklist

- [x] Outbox claim/ack known-abort retry, exact rollback, bounded exhaustion,
  nonretryable/legacy/domain behavior, one publisher call, drop and takeover/expiry
  races retain delivery/generation fencing and at-least-once semantics.
- [x] Both retention classes preserve atomic multi-record rollback, counters/cursor,
  actor/reason and eligibility through retry, exhaustion/nonretryable/legacy/domain,
  drop and competing maintenance/locked-prefix races.
- [x] Runtime composition and existing publication/retention/shared retry
  regressions pass; guides, operations, inventory and milestone record evidence.

<a id="decision-0097-consequences"></a>
### Consequences

No schema, core port, HTTP or automatic runtime policy changes. Queue hold/weight and partition pause/drain extend this pattern in
[0098](#decision-0098). Other administrative writers
remain separate retry integrations. Injected SQLSTATE tests are not
engine deadlock cycles or ambiguous network commit proof. Dedicated load execution
and representative performance/storage acceptance remain deferred under 0094.

<a id="decision-0098"></a>
## 0098 — Queue and partition mode control transaction-conflict retry

Status: Implemented.

<a id="decision-0098-context"></a>
### Context

Publication/retention retry is implemented in 0097. Audited administrative
writers still erase SQLSTATE before returning errors. Queue hold/weight and
partition pause/drain are desired-state commands: a successful aborted retry
must describe the current locked state, not the state from its failed attempt.

<a id="decision-0098-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to queue hold,
queue weight and partition pause repositories; the latter covers both pause and
drain ports. Preserve single-attempt `new` and existing public errors/outcomes.
Reuse 0090's bounded known-abort classifier (`40001`/`40P01` only). Connection or
unknown-commit failures, domain errors and successful refusals/no-ops never retry.
Keep decode failures as nonretryable public errors even when their legacy error
variant is Unavailable; retain raw SQLSTATE only for executed SQL operations.

Each retry repeats the complete original desired-state transaction with the same
scope, actor/reason and desired hold/weight/mode. Drop the aborted transaction
before jitter/backoff. Reacquire partition then queue locks where applicable;
reload current mode, weight and maximum. Apply ordinary rules anew: pause/resume
refuses draining mode, stop-drain refuses paused mode, and weights remain bounded
by the current maximum. A competing setter can make the desired state a no-op.
No-op/missing/refused outcomes create no audit. A distinct current-state change
records actual before/after values and original actor/reason in one committed
audit. No failed attempt contributes an audit or changes scheduling membership.

Preserve FIFO/credit/funded visits, counters, rate slots, coordinator authority
and current leases. Drain continues accepted work while blocking new admission;
pause/hold retain their existing gates. No loop invokes a handler or publisher,
changes event bodies, or repeats application authorization. Dropping during
backoff starts no later transaction. Application request/operation budgets must
cover database waits and retry delays. No core port, schema or HTTP changes.

<a id="decision-0098-acceptance-checklist"></a>
### Acceptance checklist

- [x] Hold/release and weight retry exact mutations/audit once, preserve complete
  unrelated state, and keep no-op/missing/weight-maximum behavior.
- [x] Pause/resume and drain/resume retry exact mode/audit once, retain live leases,
  and revalidate draining/paused exclusions after backoff.
- [x] All controls cover exhaustion/nonretryable/legacy/drop and competing setter
  races, including actual before/after audit and current maximum revalidation.
- [x] Existing direct controls, scheduling and authenticated management regressions,
  shared retry checks, workspace checks and guides/inventory record evidence.

<a id="decision-0098-consequences"></a>
### Consequences

Versioned provider controls extend this pattern in
[0099](#decision-0099). Retry wake, provisioning and
repairs remain separate retry integrations. These tests do not establish real engine deadlock
cycles, ambiguous wire commits or workload acceptance. Dedicated load validation
remains deferred under 0094.

<a id="decision-0099"></a>
## 0099 — Provider policy transaction-conflict retry

Status: Implemented.

<a id="decision-0099-context"></a>
### Context

Decision 0098 covers queue and mode setters. Versioned provider start-rate,
concurrency and unstarted-capacity controls still return unavailable after known
aborts. Their current-value setters must reload policy and usage before changing
one version/audit, without revoking accepted reservations or inventing rate credit.

<a id="decision-0099-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to the three
provider policy repositories. Preserve single-attempt `new`, existing read-only
inspection and sanitized errors/outcomes. Reuse 0090's bounded known-abort loop:
only raw executed-SQL `40001`/`40P01` authorize retry. Domain/decode/validation
errors, unknown commits, connection failures and successful refusals/no-ops do not.

Repeat the original desired-value command, scope and actor/reason under the normal
partition writer lock. Drop the aborted transaction before sampling/waiting.
Reload current versions, limits, reservations and rate anchors; use fresh database
time for rate changes. A competing setter can turn the request into a no-op or a
new change with actual current before/after values. Only a committed actual change
increments that policy's version and writes its audit. Version exhaustion refuses
mutation; retries do not reset versions or reuse aborted before-state snapshots.

Rate retry retains the durable last-start anchor and sets the next slot to the
latest of fresh database time, current next slot and anchor plus desired interval.
Do not infer a new start or pull a committed slot forward. Concurrency retry keeps
the current unstarted cap as its minimum and preserves reservations above a lower
new ceiling. Unstarted-cap retry rechecks current concurrency and unstarted usage,
refusing newly over-concurrency or busy decreases. No lease, handoff, credit, FIFO,
counter, scoped-user rate, coordinator or unrelated policy version is changed.

Keep inspection single-statement/read-only. No handlers, publishers, event encoders
or application authorization run in retry. Application request/operation deadlines
bound database waits/backoff; dropping during backoff starts no later transaction.
No schema, core port or HTTP changes, defaults or implicit runtime policy.

<a id="decision-0099-acceptance-checklist"></a>
### Acceptance checklist

- [x] Rate retries retain anchor/slot conservatism, fresh database time, one
  version/audit, no-op inspection/replay and original actor/reason.
- [x] Concurrency and unstarted retries preserve live reservations and unrelated
  state, version/audit once and revalidate current cap/concurrency/usage.
- [x] All three cover exhaustion/nonretryable/legacy/domain/drop and competing
  setters, including actual before-values and version exhaustion after backoff.
- [x] Direct rate/limit/scheduling/management and shared-loop regressions,
  all-feature checks, guides and milestone/inventory record verified evidence.

<a id="decision-0099-consequences"></a>
### Consequences

Retry wake and provisioning extend this pattern in
[0100](#decision-0100). Audited repairs remain
a separate retry integration. This package does not add scoped-user rate mutation
or deployment ranges. Injected
SQLSTATE fixtures are not engine deadlock cycles or ambiguous wire-commit proof.
Dedicated load execution remains deferred under 0094.

<a id="decision-0100"></a>
## 0100 — Retry-wake and provisioning transaction-conflict retry

Status: Implemented.

<a id="decision-0100-context"></a>
### Context

Decision 0099 covers provider policy setters. Conditional retry wake and
create-only partition/global provisioning remain single-attempt writers. A retry
must not silently target a later retry cycle or overwrite existing configuration.

<a id="decision-0100-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to retry wake,
partition provisioning and global capacity provisioning. Preserve single-attempt
`new` and existing public errors/outcomes. Reuse 0090's bounded known-abort loop
for executed SQLSTATE `40001`/`40P01` only. Domain/decode/validation errors,
unknown commits, connection failures and successful no-op/refusal outcomes never
retry. Drop aborted transactions before sampling/waiting; application operation
budgets include database waits and backoff. Dropping backoff starts no later work.

Retry wake retains original job/scope, expected lifecycle version and actor/reason.
Repeat discovery and the full locked transaction. Revalidate scope, version,
retry state, current head, cancellation, unleased state and fresh database time.
Do not refresh the expected version or target another job/retry cycle. A competing
wake returns AlreadyReady; claim or later lifecycle changes retain normal stale/
refused outcomes. Preserve FIFO, credit, rates, counters, leases, attempts, mode/
hold gates and lifecycle version. Commit only readiness and one audit, with fresh
before/after times and original trusted identity. Keep both post-audit and write
business-deadline guards, including rollback on a late elapsed deadline.

Provisioning retains the original validated policy/limit and actor across full
transaction retries. Validate the actor before database work. Reattempt the
existing create-only insert/conflict check: a matching committed row returns
AlreadyPresent; a different configuration returns the existing conflict error.
No retry resets mode, counters, coordinator, queues, policy versions or usage.
Creation and its audit commit together once; aborted creations leave neither row
nor audit. A concurrent creator during backoff can win with a matching or
conflicting configuration, without the failed caller overwriting it. Global and
partition audit scopes stay distinct. No new configuration defaults or policy
update semantics are introduced.

<a id="decision-0100-acceptance-checklist"></a>
### Acceptance checklist

- [x] Scoped/unscoped wake retries commit one readiness/audit, preserve unrelated
  state and observed version, and cover scope/version/head/cancel/deadline races.
- [x] Partition/global creation retries commit one row/audit and retain matching/
  conflicting/no-op behavior through concurrent creators and live stored state.
- [x] All three cover exact rollback on exhaustion/nonretryable/legacy/drop and
  domain refusals with no extra jitter; existing direct/shared/management and
  workspace checks plus guides/inventory record verified evidence.

<a id="decision-0100-consequences"></a>
### Consequences

Audited repairs extend this pattern in
[0101](#decision-0101). No schema, core port,
HTTP or automatic runtime policy changes. Injected SQLSTATE fixtures are not real
engine deadlock cycles or ambiguous wire-commit proof. Load validation remains
deferred under 0094.

<a id="decision-0101"></a>
## 0101 — Audited repair transaction-conflict retry

Status: Implemented; application-writer coverage audited.

<a id="decision-0101-context"></a>
### Context

Decision 0100 completes conditional wake and create-only setup retries. Audited
head/queue/partition/global repair remains single-attempt. Repair must recount
current durable membership under writer locks after a confirmed abort rather
than apply a previously observed correction or enlarge a verification budget.

<a id="decision-0101-decision"></a>
### Decision

Add explicit `with_transaction_retry(pool, policy)` constructors to head repair,
atomic queue repair and counter repair repositories. Counter repair's policy
covers both partition and global ports. Preserve single-attempt `new` and all
existing sanitized errors/outcomes. Reuse 0090's bounded known-abort classifier
for executed SQLSTATE `40001`/`40P01` only. Domain/decode errors, connection or
unknown-commit failures and successful no-op/refusal outcomes never retry.

Retain original exact scope, actor/reason and verification limit. Drop the
aborted transaction before sampling/waiting; reacquire normal writer locks and
recount at most that same limit plus one. No prior read/check/report supplies
correction values. Recheck current policy limits and sequence bounds each time.
Incomplete, above-policy, missing and head-only count-mismatch observations stop
normally without mutation/audit. A competing successful repair can make retry a
no-op. A later distinct drift is corrected from its actual locked before values.

Head-only repair retains its count-equality condition and clears earned credit
only when repairing the head. Atomic queue repair corrects head/count together;
head changes clear credit/funded visit, count-only changes retain them. Partition
repair recounts pending/in-flight/unstarted under the partition lock. Global
repair recounts active pending membership under the singleton capacity lock.
Neither port changes other scopes. Correction and audit commit together once;
aborted attempts contribute neither. Preserve jobs, leases, FIFO allocators,
rates, modes, policies, coordinator and outbox. Current over-limit reservations
remain a conservative refusal, even after a deliberate concurrency decrease.

Application authorization and operation deadlines remain outside retry; deadlines
include lock/database waits and backoff. Dropping backoff starts no later work.
No core port, schema, HTTP or default policy changes. Read-only reconciliation
remains independent and never authorizes a repair.

<a id="decision-0101-acceptance-checklist"></a>
### Acceptance checklist

- [x] Head/atomic queue retry exact corrections and audit once, preserve unrelated
  state and credit rules, and revalidate budget/count/sequence/policy refusals.
- [x] Partition/global retry fresh bounded counts under the right locks, preserve
  other scopes, and revalidate current limits/membership and actual before values.
- [x] All ports cover exhaustion/nonretryable/legacy/drop and competing repair/
  membership changes; direct/shared/management and workspace checks pass.
- [x] Audit production writer entry points for explicit retry coverage and record
  evidence/limits in the inventory and milestone without closing unrelated work.

<a id="decision-0101-consequences"></a>
### Consequences

This closes planned application-writer retry integration when the coverage audit
passes, not the entire main implementation or deployment acceptance. SQLSTATE
injection is not an engine deadlock-cycle or ambiguous wire-commit drill. Dedicated
load execution remains deferred under 0094.

<a id="decision-0101-production-writer-coverage-audit"></a>
### Production writer coverage audit

Source reviewed at `e3e41c2`, after both repair implementation commits. Review
started from mutating SQL and executed statements in the
[PostgreSQL source](../../crates/wdrr-scheduler-postgres/src), then traced every
public mutation port/inherent method, private retry boundary and delegated
recovery constructor. All 31 writer/recovery modules expose an explicit retry
constructor: 27 execute SQL and four forward policy to a shared recovery writer.
Constructor presence alone was not accepted as evidence of call-path coverage.

| Modules | Mutating entries | Confirmed retry boundary | Decision/evidence |
| --- | --- | --- | --- |
| `admission` | `admit` | Full original admission transaction | [0090](#decision-0090) |
| `dispatch/coordinator` | `acquire`, `renew` | Shared transition retains optional expected fence | [0091](#decision-0091) |
| `dispatch/ring`, `dispatch/claim` | `prepare`, `dispatch/claim` | Full original budget/candidate/fence/token transaction | [0091](#decision-0091) |
| `dispatch/attempt_start`, `dispatch/decline`, `dispatch/lease_renewal` | `start`, `dispatch/decline`, `renew` | Full token/claim/attempt transaction; decline's shared release retains expired-only flag | [0092](#decision-0092) |
| `lifecycle/completion` | Success, failure, started cancellation `acknowledge` | Shared terminal transaction; aliases and public outcome/error mappings follow classification | [0093](#decision-0093) |
| `lifecycle/retry` | `schedule_retry` | Original attempt/budget/delay; fresh readiness | [0093](#decision-0093) |
| `lifecycle/cancellation` | `cancel`, `cancel_scoped` | Original command and optional scope discovery/transaction | [0095](#decision-0095) |
| `lifecycle/expiry` | Global/partition passes and scoped/unscoped job expiry | One candidate transaction; discovery/pass stays outside | [0095](#decision-0095) |
| `recovery/handoff` | `recover_expired` | Constructor forwards policy to decline; each release revalidates expired-only authority | [0096](#decision-0096) |
| `recovery/started_lease` | `recover_expired` | One candidate transaction with original delay | [0096](#decision-0096) |
| `recovery/exhausted_lease` | `fail_exhausted` and shared terminal reasons | One candidate terminal transaction | [0096](#decision-0096) |
| `recovery/expiry`, `recovery/cancellation`, `recovery/insufficient_window` | Deadline, cancellation, insufficient-window passes | Constructors forward policy to shared exhausted-lease writer; reason stays fixed | [0096](#decision-0096) |
| `outbox/dispatch` | `dispatch_one` | Independent single-statement claim/ack loops; publisher outside both | [0097](#decision-0097) |
| `retention` | `scrub` | Whole atomic bounded pass | [0097](#decision-0097) |
| `queue/hold`, `queue/weight` | `set_held`, `set_weight` | Full desired-state transaction | [0098](#decision-0098) |
| `partition/mode` | `set_paused`, `set_draining` | Separate original command transactions on the same configured repository | [0098](#decision-0098) |
| `partition/rate`, `partition/concurrency`, `partition/unstarted_capacity` | Rate, concurrency and handoff-cap setters | Full original desired policy transaction; inspections excluded | [0099](#decision-0099) |
| `lifecycle/retry_wake` | `wake_retry`, `wake_scoped_retry` | Original observed-version command and optional scope | [0100](#decision-0100) |
| `provisioning`, `capacity_provisioning` | `provision` | Full create-only transaction after actor validation | [0100](#decision-0100) |
| `queue/head_repair`, `queue/repair` | `repair_head`, `repair_queue` | Full locked recount/correction/audit with original budget | This decision; `queue_repair_retry_postgres` |
| `counter_repair` | Partition/global repair | Separate full recount/correction/audit transactions | This decision; `counter_repair_retry_postgres` |

Executed SQL inside retry boundaries retains raw errors as
`TransactionFailure::Storage`; pure decoding/validation remains nonretryable
`Domain`, including legacy public Unavailable variants. The remaining early
Unavailable mappings were checked: bounded recovery/expiry discovery reads stay
single-attempt, while coordinator/queue-hold conversions are decoding, not SQL
execution. Read-only inspection/reconciliation and schema migration tooling
(`migrate_postgres`, delegated to SQLx) are outside application-writer retry
configuration. Database triggers run inside their calling writer transaction.

All `new(pool)` constructors intentionally remain single-attempt. Configuring one
adapter does not configure siblings, runners or application SQL automatically.
Evidence in the linked decisions includes rollback/race fixtures and a shared
actual engine serialization conflict. It does not claim real engine deadlock
cycles, wire acknowledgement loss, deployment failover or deferred load acceptance.
Update this audit when adding another durable writer or changing its retry boundary.

Later additions: decision [0102](operations.md#decision-0102) adds the
`user_rate` writer with an original desired-policy transaction. Decision
[0107](runtime.md#decision-0107) adds `audit_reporting`: create-only binding
and one bounded historical backfill transaction each retry independently with
the original command/identity/limit. The frozen checkpoint and binding are
reloaded under their singleton lock; sink calls are never inside retry. Reporting
claim and acknowledgement now have separate transaction retry boundaries. Claim
may reselect current eligible intent after a known abort; ack retains the original
receipt and rechecks generation/expiry. Neither loop invokes a sink. Independent
claim/ack injection fixtures prove rollback and refuse nonretryable errors.
