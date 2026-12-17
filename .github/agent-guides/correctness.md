# Scheduler correctness guide

Read the active [WDRR design](../../docs/0002-wdrr-scheduler-design.md) before
changing scheduling or lifecycle behavior. This guide is a review checklist;
the design owns the full contract. Resolve undecided product semantics in
Milestone 0 and record the decision before coding around it.

## Scheduling and replicas

- Identify the fairness partition `(namespace, tenant, provider)` and the
  configured user-rate scope for every claim. Do not derive either from a pod
  or worker ID.
- Treat the provider partition as the shared dispatch lane over user FIFOs,
  not as a second durable FIFO of selected jobs. Strict WDRR orders committed
  claims; stalled or declined handoffs can reorder actual network starts.
- WDRR adds quantum once per visit, caps deficit, spends positive job cost, and
  persists the cursor/visit phase. A queue with remaining spendable credit can
  retain the cursor. A bounded scan must resume until all active queues have
  had a chance. Preserve the snapshotted turn end across preparation, claim
  and failover. Rejoining empty queues get fresh positions. End blocked laps
  early and await rollback on fence loss. Redis hints cannot hide a queue.
- `WdrCredit` reports affordability only; it does not establish job eligibility
  or authorize a claim. Revalidate the current FIFO head under the required
  locks, then commit its debit and cursor movement with the lease. Advancing a
  cursor clears its funded-visit phase; a blocked queue keeps bounded residual
  deficit without earning another quantum. See
  [decision 0020](../../docs/decisions/contracts.md#decision-0020).
- A claim must lock and verify the current coordinator fence and recheck head,
  deadline, prospective rate, cost, and concurrency before committing a job
  lease. After blocking row locks, sample PostgreSQL time again for the
  coordinator expiry, both rate slots, head readiness and lease timestamps.
  Existing job leases remain valid after coordinator takeover and are fenced
  by their own tokens.
- Begin each claim attempt explicitly at `READ COMMITTED` without changing
  the pool's session defaults. If the first rate lookup misses a tenant or
  namespace key, recheck it without locking in a separate statement after
  sampling the clock. If a peer created the row, roll back the FIFO locks to
  a savepoint, retain the partition lock and reacquire rate, queue and job
  in order. Refresh time and revalidate. Bound this to one restart within
  the transaction.
- Both pending and retry-wait heads must recheck database-time readiness at
  preparation and claim, including the whole handoff, handler and safety
  window. Retained credit follows the first active FIFO successor across
  terminal gaps. A due retry needs no separate state-promotion write.
  Preparation checks for a closed user slot before taking a job lock.
  A closed slot or outstanding lease still needs a non-locking FIFO head
  check. Before awarding credit, recheck the scoped rate in a fresh
  statement using the post-lock time.
- There is at most one leased head in a user/provider FIFO in strict mode.
  Losing a user rate slot on a current prepared head must commit a fenced
  cursor advance and clear funding without a debit or reservation.
  Retry or a queue hold blocks only that FIFO. Continue promptly past an
  ineligible user while another is ready; a bounded scan cannot report idle
  merely because its budget ended. Provider partitions make progress
  independently. See the accepted [flow policy](../../docs/decisions/contracts.md#decision-0013).

## Transaction boundaries

- Use PostgreSQL server time for rate slots, eligibility, expiry, and leases.
  Persist WDRR movement, concurrency, and the job lease atomically at claim;
  do not charge user/provider start-rate slots there. Bound unstarted leases
  by count and a short nonrenewable handoff deadline.
- Acquire shared rows in the documented order: global capacity if needed,
  partition, scoped user-rate state if needed, user queue, then job. Revalidate
  any keys discovered before locks. Keep transactions short and retry deadlocks
  with a bound.
- Idempotent admission must not allocate another FIFO sequence or charge quota
  for the same logical job. Terminal transitions update head, counters, and
  outbox exactly once. Verify stale lease tokens fail safely.
- Administrative counter repair must recount authoritative jobs after taking
  the normal scope writer lock: partition for its pending and lease counters,
  global capacity for global pending membership. Refuse incomplete samples and
  counts above policy limits. Commit before/after audit with the correction;
  a prior read-only report cannot supply repair values. User-queue repair takes
  partition then queue locks, corrects head and pending count together, and
  clears WDRR credit only when the head changes.
- Scoped reconciliation/repair HTTP must distinguish bounded observations from
  exact verification. Incomplete samples include the lookahead row, return null
  exact counter-match flags, and do not certify consistency. Authorize each
  partition/queue check or repair before parsing. Repairs accept reason and
  budget only; re-count under writer locks and atomically audit actual changes.
  No-op, incomplete, or over-policy results must not create new audit/events.
- A worker atomically rechecks and charges provider/scoped-user start-rate
  slots and marks attempt start in a fenced transaction before calling an
  external provider. Only after that commit may it pass `StartedAttempt` to
  `JobHandler`; a prestart `ClaimedJob` is not a call authorization. Call start
  does not release the provider concurrency permit. Expired leases before and
  after attempt start have different retry implications. An uncertain
  external result remains an at-least-once risk.
  Follow [decision 0014](../../docs/decisions/contracts.md#decision-0014)
  and the accepted
  [0017 handoff policy](../../docs/decisions/contracts.md#decision-0017).
  Decline an unstarted lease promptly if its slot or mode changed, refund only
  its bounded WDRR cost under the current cap, audit truncation, and release
  reservations once. A matching displaced handoff blocks start and requires
  a prompt fenced decline with full credit truncation, even after the
  restored head leaves. A late worker must fail the token check. Numeric limits
  still require Milestone 0 validation.
- Do not call the handler after an ambiguous or stale attempt start. A
  cancellation request blocks prompt decline and keeps the lease for terminal
  recovery, including a request that races with a different start block.
  Bound the handler call by the claim-time request budget. A timed-out call is
  uncertain; leave its started lease to fenced recovery instead of recording
  a guessed result or immediately retrying it. Recheck the handoff, lease
  and business deadlines after both rate writes before authorizing execution.

- Under [0118](../../docs/decisions/runtime.md#decision-0118) only typed
  unavailable worker writes use the interruptible retry delay. Keep shutdown
  declines and permanent failures visible to the caller. Never replay an
  uncertain attempt in the polling loop. Check external and sibling shutdown
  after dispatch before entering the worker.

- Partition pause/resume must preserve existing leases and serialize with
  admission, claim, and attempt start under the partition lock. Started workers
  can still finish. This control refuses draining mode; use the explicit drain
  port to enter or leave drain. Drain blocks new admission but permits existing
  FIFO work, retries, claims, and starts. Stopping drain must not resume paused
  mode; an empty draining partition stays draining until explicitly resumed.
- On partition creation, validate the initial user and provider intervals
  against the insertion time. If either slot falls outside UTC years
  0001–9999, roll back before audit. Existing partition retries preserve
  their create-only matching and conflict outcomes.
- Provider interval updates must take the partition lock and retain the maximum
  of database time, the old next slot, and the last authorized anchor plus the
  new interval. Both provider and shared-user rate updates must preserve
  UTC years 0001–9999 for audit export. Recheck both calculated slots at
  attempt start before charging either. An unexportable slot rolls back the
  marker and leaves the claim unstarted. Audit and version actual policy
  changes atomically. Matching settings
  do not move slots or increment versions. Preserve legacy start-anchor tracking
  during mixed-version deployment; policy writes are not provider starts.
- Concurrency changes must lock the partition, preserve existing reservations,
  version and audit actual changes, and refuse a maximum below the unchanged
  unstarted cap. Counts above a decreased maximum are valid; claim must check
  capacity under the lock and again on its reservation update. Attempt start
  retains its already-reserved permit. Do not restore the old database check
  requiring current in-flight usage below the configured ceiling.
- Unstarted-cap changes must lock the partition and refuse values above current
  concurrency or below current unstarted reservations. Preserve existing leases,
  handoff deadlines, rates, credit, and the schema's count bounds. Version and
  audit actual changes atomically. Claims must enforce the smaller of caller and
  stored caps on the shared count under the lock and on the final reservation
  update; a stale caller cap cannot bypass a lower durable cap.
- Weight changes must check the locked partition maximum without minting new
  credit or clearing a funded visit. Preserve deficit on increases and decreases;
  use the new quantum only at the next unfunded eligible visit. Audit the change
  in the same transaction.

## Lifecycle and integration

- Applications may request supported idempotent cancellation and expiry.
  Job-sideline quarantine/release is optional under 0083. Retention/cleanup is
  required; bounded payload scrubbing is implemented under 0084 and must preserve active/leased jobs, unpublished events,
  and required idempotency, audit, and reconciliation records.
  The scheduler also enforces persisted deadlines when application automation
  is delayed or absent.
- If job sideline is later implemented, it leaves the active FIFO; release
  must admit a linked successor at the tail. A queue hold preserves the FIFO and blocks it until
  released. Leased work cannot be presumed unexecuted after attempt start.
- Administrative retry wake must require the inspected retry's lifecycle version,
  lock partition then queue then job, and revalidate identity and current head.
  Only a future, unleased, uncancelled retry-wait head before its deadline may
  change readiness. Audit old/new readiness atomically and recheck deadline after
  audit. Preserve lifecycle version/state, attempts, rates, counters, credit, and
  held/paused gates. Reject stale requests after claim or a later retry cycle;
  do not treat lifecycle versions as retry ordinals or emit terminal outbox events.
  HTTP retry wake requires exact partition/user/job authorization before parsing
  the body. Enforce scope during routing discovery and repeat it in the locked
  job lookup; a separate ownership read cannot authorize a job-ID-only mutation.
  Scope changes or disappearance during lock waits return NotFound without
  exposing lifecycle versions. Audit the authenticated actor, never a body actor.
- HTTP cancellation and expiry require distinct exact-target permissions before
  body parsing. Use scoped ports with all partition/user/job predicates at
  discovery and in the locked job lookup; do not compose a prior scope read with
  a job-ID-only mutation. Follow global-capacity/partition/queue/job lock order.
  Scope changes/disappearance return NotFound before lifecycle decoding. Preserve
  immediate unstarted cancellation, requested started cancellation, and due-only
  unleased expiry. Event bodies/limits are application supplied, and repeats
  create no extra audit or outbox rows. See decision 0075.
- Partition health must remain a point observation of stored policy and counters,
  not proof of an eligible queue, coordinator authority, or completed drain. Allow
  in-flight counts above a decreased ceiling. Active-queue inspection must include
  held queues, limit candidates before head lookups, and never change the ring or
  grant credit. Decode only returned queues, not the lookahead; distinguish missing
  partitions from empty pages and state the limits of cross-page membership.
- Scoped job/history inspection must authorize the exact partition, effective
  user, job, and operation before repository access. Apply all identity predicates
  in the database statement before decoding. Missing/wrong-scope jobs return no
  metadata. A delivery scope witness and bounded page share one statement; known
  empty history differs from a missing job. Decode only returned rows, keep
  lookahead bounded, and never expose payloads or mutation tokens.
- Outbox health aggregation must operate on a capped prefix plus a completeness
  lookahead. Use dispatch eligibility for reusable deliveries. Ready, claimed,
  exhausted and not-yet-eligible counts must cover exactly the sample.
  Never present incomplete sample counts as global totals or infer
  publisher idleness from a partial sample. Backlog page continuation uses both
  creation time and delivery ID without timestamp rounding.
- Global outbox HTTP requires a separate global authorizer and independent page
  and health permissions before query parsing or storage. Check the original
  fractional digits before any timestamp parser can truncate. Preserve paired
  microsecond timestamp/ID cursors; PostgreSQL owns the ID tie-breaker collation.
  A full-page continuation hint can lead to an empty page. Incomplete health
  counts describe only an oldest prefix and cannot prove publisher idleness.
  Keep these reads outside partition/job grants and publication authority.
- Record outcome and delivery intent together in the transactional outbox.
  Claims use next eligibility and delivery ID. Inspection retains creation
  order. The publisher may repeat a delivery ID and consumers must be idempotent.
- L1 memory and Redis hold only rebuildable caches, candidate hints, or
  management views. Test the authoritative PostgreSQL fallback under stale,
  missing, and unavailable caches.

Global capacity HTTP uses the separate read-only and repair-enabled constructors
in decision 0078. Require independent global `CapacityAuthorizer` permissions
before parsing or repository access; partition/job and outbox access does not
imply capacity access. Preserve bounded lookahead/null incomplete matches.
Repairs accept reason/budget only and recount under the singleton capacity lock,
which also excludes admissions and terminal transitions across partitions.
Audit authenticated actors and actual corrections atomically; no-ops and refused
counts add no audit. Preserve all queue/partition state and policy limits.

- Aggregate eligibility diagnostics (0079) classify a bounded active ring prefix
  in one database snapshot and reuse point-queue blockers. Limit candidates
  before bounded stored-head/shared-rate lookups. Exclude the completeness
  lookahead from decoding/counts; it cannot invalidate a valid prefix. Counts
  across blockers may overlap. No observed blockers grants no execution or
  coordinator authority. Oldest readiness/age describe only sampled eligible
  heads and time since persisted readiness; never imply continuous eligibility,
  exact totals from incomplete samples, reconciliation, or completed drain.

- Metrics (0080) are observations, never authority. Preserve independent global
  authorization, bounded fixed target aliases/budgets, sample completeness and
  per-read observation times. Omit absent age rather than fabricating zero.
  Scrapes have no cross-scope atomic snapshot and fail without partial exposition.
  Recovery observers run after returned batch results, receive no identities or
  error bodies, and must not block/panic. Count returned earlier commits even
  when a later batch fails; never infer unreturned commits after errors/timeouts.
  Local counters reset and are not exact durable totals or liveness indicators.

- Provider-client timeouts and their classification are application owned (0081).
  A returned generic outcome uses the ordinary fenced transition path. The
  separate handler_timeout bounds the whole asynchronous handler future; its
  exhaustion provides no result and preserves the started lease for recovery.
  It does not prove external cancellation or preempt non-yielding blocking code.


- Retention (0084) changes only terminal payload/published body content and its
  audit. Limit candidates before blocker probes or locks. Cleanup locks only the
  target job/delivery and never acquires scheduling writer locks afterward.
  Recheck eligibility after locking; preserve unpublished intent and active/leased
  work. Keep original content digests and exact other immutable admission fields,
  identity/delivery history, and audit indefinitely. Repeated lifecycle commands
  must retain their original delivery identity. Future physical cleanup requires
  a separate design; scrubbing is not proof of filesystem/backup erasure.


Transaction retries (0090) must retain SQLSTATE privately until the adapter can
distinguish known-abort `40001`/`40P01` from unavailable or uncertain-commit errors.
Explicitly configured admission, coordinator, ring preparation, claim and
attempt-start, decline, lease-renewal, terminal completion, live retry, application
cancellation and individual expiry adapters currently retry those aborts.
Coordinator renewal must retain and revalidate its original fence after backoff;
aborted writes mint no fence. Drop the old transaction before jitter/backoff
and re-run normal locks, immutable-input and database-time policy/deadline
checks. Admission, coordinator acquisition and renewal, preparation, claim,
attempt start, handoff release, lease renewal, completion, retry scheduling,
cancellation, individual expiry, lease recovery, administrative controls
and repairs must await outer rollback on pre-commit errors and refusals.
Finish transactions on unchanged outcomes before returning, too. A savepoint rollback
can retain the partition lock.
Preserve the original SQLSTATE after a successful rollback
and return `Unavailable` without retrying if rollback fails. Never retry
arbitrary storage errors or publish/call handlers in the transaction loop.
The attempt limit includes the first try. Exhaustion consumes no extra jitter.
A claim retry retains the original candidate, fence, worker and token. Token reuse
is allowed only inside the known-abort loop. After an unavailable result
escapes, new dispatches still require fresh tokens. Preserve duplicate-token
domain errors and never prepare a replacement head inside retry.
Lifecycle recovery now also supports explicit per-candidate retry (0096);
publication and atomic retention now also support explicit retry (0097).
Administrative writers now also support explicit retry (0098–0101); the
[coverage audit](../../docs/decisions/retries.md#decision-0101-production-writer-coverage-audit)
traces every current application-writer entry and documents exclusions. Live
retry keeps the job-attempt budget and application delay fixed, recomputes
readiness from fresh database time, and releases the permit/audit once. Terminal retries preserve original event/attempt inputs and atomic
FIFO/counter/outbox/audit transitions; they never replay the handler. Renewal
retries retain the original token and stored lifetime cap; completion or expiry
racing backoff cannot be undone. Attempt-start retries recheck all gates and charge only one committed
marker/rate pair; AlreadyStarted is not another handler authorization.

Application cancellation transaction retries (0095) must reload locked job state
after backoff. An aborted terminalization releases no quota/lease and writes no
outbox/audit. A competing request or cancellation returns the existing no-op or
receipt outcome; no loop may replay provider execution. Scoped predicates remain
in discovery and the locked lookup on every retry.

Expiry retries (0095) retain the candidate identity and original event/audit
inputs but reload locked state and database time. Earlier candidates in a bounded
pass remain committed on later exhaustion. No-op receipt/leased/not-due/terminal
outcomes stop retry normally; aborted candidates change no head/count/version.

Handoff recovery retries (0096) preserve original candidate identity/token and
normal writer lock order. Refund/reservations/version/audit commit once. A
replaced token, started marker, cancellation or changed deadline/handoff timing
after backoff is skipped. Earlier batch commits survive later exhaustion.

For both expired handoff release and started retry recovery, check the
business deadline again after audit. Roll back elapsed candidates including
credit, permits and audit so terminal leased expiry can process them.

Started recovery retries (0096) preserve FIFO, pending quotas, credit and rates;
readiness/permit/version/audit commit once. Recheck token, cancellation, current
lease expiry and deadline window after backoff. Never rescan a bounded pass or
resample an application retry delay in the transaction loop.

Terminal recovery retries (0096) retain reason, original event/limits and discovered
token. Recheck each reason under normal locks and fresh time. A cancellation or
passed deadline can invalidate a failure reason; do not switch reason in its retry
loop. FIFO/capacity/version/outbox/audit commit once, including unstarted releases
for deadline/cancellation. Later candidate errors retain earlier commits.

Outbox retries (0097) never wrap dispatch_one or publisher I/O. A known-aborted
claim mints no generation. Ack retries preserve delivery/generation; exhaustion
returns unavailable after transport acceptance, while expiry/takeover returns
LeaseLost. Neither permits a publisher replay inside the same dispatch.

Retention retries (0097) differ from per-candidate lifecycle recovery: every
record and audit in a failed pass rolls back together. Preserve original command
inputs and use fresh time/discovery/blocker checks after backoff. An unrelated
committed scrub remains intact; never report aborted counts or add scheduling locks.

Queue control retries (0098) change only desired held/weight fields and audit.
Keep FIFO, earned credit/funded visits, pending/lease counters, leases and rates
unchanged. A competing setter can make retry a no-op; a changed weight maximum
can refuse it. Audit actual locked before/after values, never aborted snapshots.

Pause/drain retries (0098) must revalidate mode after backoff: pause/resume never
changes draining; stop-drain never resumes paused. Entering drain can replace
paused. A competing setter can make the request a no-op or change its audited
before value. No aborted mode change may revoke leases, release quota or add audit.

Provider rate retries (0099) cannot reconstruct last-start from an extended slot
or pull committed slots forward. Retry uses max(fresh time, current slot, current
last-start plus desired interval). A start during backoff must survive and bound
the new slot. Only the committed change advances policy version and audit.

Capacity policy retries (0099) preserve reservations above decreased concurrency
and recheck the current unstarted floor. Unstarted retry rechecks concurrency
and current usage, refusing a newly invalid/busy decrease. Never revoke leases,
refund credit or release counters to make a requested limit fit. Audit actual
current values/versions after competing setters; exhausted versions do not reset.

Retry-wake retries (0100) keep expected version, identity and actor/reason fixed.
Reload scope, head, state/cancellation and fresh time under normal locks. Competing
wake can return AlreadyReady; claim/cancellation can make the old version stale.
No aborted wake changes readiness, audit, FIFO/credit, rates, counters or leases.

Provisioning retries (0100) cannot become configuration updates. An aborted
creation leaves neither configuration nor audit; a competing matching creator
returns AlreadyPresent and a different one returns the original conflict error.
Preserve current runtime state and distinct partition/global audit scopes.

Queue repair retries (0101) cannot widen a verification budget or repair allocator
state. A competing repair/admission can make the original request incomplete or
already correct. Audit actual locked before values; only a changed head clears
credit/funded visit, while count-only atomic correction retains them.

Counter repair retries (0101) must recount after locking, including after a
competing repair and admission. Keep the original limit plus one lookahead and
refuse incomplete/over-policy counts, even for deliberately lowered concurrency.
Only actual selected-scope correction/audit commits; other scopes and jobs stay intact.


Under [0102](../../docs/decisions/operations.md#decision-0102), shared user-rate setters
lock only the exact existing rate row and audit its provider/tenant/namespace key.
Never acquire a partition lock after that row lock. Reject a version-one
interval mismatch only for an otherwise claimable head. A stale candidate
leaves the cursor unchanged. A current head with a closed user slot yields
its visit even if its default conflicts. Later versions supersede defaults.
A start requires its claim's current scope/version and uses the locked shared
interval. Write its anchor with both slots and the marker. Policy setters retain
the anchor and committed slot, increment once, and cannot create absent rows.
Upgrade claim/start readers before enabling changes; old writers may refuse
changed policies safely but do not ensure progress. Shared authority cannot be
inferred from authorization for a single participating partition.


Under [0103](../../docs/decisions/runtime.md#decision-0103), wake hints are read-only
advice, never candidates. Keep each original monotonic polling deadline, including
hint-read time; use only database-relative durations. Incomplete, malformed,
missing and failed reads fall back to that deadline. Floors cannot extend it.
Earlier `Continue` scans stay prompt; only an existing consecutive-scan yield may
use a hint to shorten its configured pause. Never retain local dispatch locks or
writer transactions during hint reads. Shutdown cancels reads/sleeps; pool lane
validation includes the combined claim timing and precedes all dispatch. Preserve normal fences/claim/start revalidation.


0104's cached inspection controller never supplies authoritative candidates or
scheduling mutations. Redis expiry is advisory residency; promote a Redis body
only within its remaining expiry and the L1 TTL. A known policy-version floor is
checked on every read layer, but does not certify current live counters. Cache
loss/errors/invalid entries fall back to source; source failure stays failure.
Rebuild/remove must touch only bounded exact keys and preserve durable state.


Cached wake timestamps describe the original database observation; never advance
them with application wall time or treat cache TTL as a new readiness age. 0103
normal polling caps still include every wrapper/backend/source wait. Stale complete
advice cannot bypass current hold/FIFO/fence/token/start checks; source errors or
cache loss never suppress authoritative polling. Only explicit advisory port
composition may intentionally omit full cache provenance.
