# Diagnose dispatch, saturation, and provider outage

## Establish scope and observe

1. Inspect partition health and its bounded eligibility report with independent
   `InspectHealth` and `InspectEligibility` permissions:

   ```sh
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/health"
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/eligibility?limit=100"
   ```

2. Record `observed_at`, `sample_limit`, `sampled_count`, `complete`,
   `eligible_count`, and `blockers`. Multiple blockers may describe one queue;
   summing their counts does not give blocked queue count. A partial ring-prefix
   sample is not a partition total. Increase the budget up to 1000 if suitable;
   otherwise inspect bounded active-queue pages. Do not sum independent samples
   or assume an incomplete zero eligible count means there is no eligible work.

3. `oldest_eligible_ready_at` and `oldest_eligible_ready_age_us` describe eligible
   heads within this sample. Age measures elapsed time since persisted readiness,
   including time spent held or rate blocked. It does not measure continuously
   eligible time, admission age, external-call latency, or a proven SLO breach.
   Null means no sampled eligible head. A partial sample's oldest readiness is
   not the partition-wide oldest head.

4. List active queues with `ListActiveQueues`, following
   `next_after_ring_position`, then inspect affected queues with
   `InspectQueueDispatch`:

   ```sh
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/queues?limit=50"
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/queues/user/dispatch"
   ```

   Pages include held queues and leased/retry heads. Page membership may change;
   a fresh pass finds newly active queues behind an earlier cursor. Ring position
   is diagnostic ordering, not authorization or a promised next claim.

## Select the supported response

| Observation | Response |
| --- | --- |
| `partition_inactive` / paused mode | Confirm the intended pause. An authorized operator may use the pause desired-state control to resume; existing leases remain valid. |
| Draining | Accepted FIFO work may continue; new admission is blocked. Diagnose queue/rate/capacity blockers. Empty stored counters do not certify completion. |
| `queue_held` | Confirm the hold's purpose and audit history. Use the authorized hold desired-state control to release it; preserve FIFO and earned credit. |
| `not_yet_available` | Wait for `ready_at`. If business policy calls for overriding a future retry, inspect that exact job and use version-conditional retry wake. |
| `head_leased` | A lease blocks the FIFO. After repair this can be a later job even when the head is pending. Inspect the leased job under its own permission and follow [lease recovery](recover-workers.md). Expired leases still reserve capacity until a durable transition releases them. |
| `provider_concurrency` / `unstarted_capacity` | Check worker health and lease age first. Capacity changes require their own audited permissions; concurrency decreases do not revoke existing reservations. |
| `provider_rate` / `user_rate` | Check persisted slots and configured intervals. Rates are ceilings, not a promise of continuous throughput. Inspect again after the slot becomes due. |
| `user_rate_policy_mismatch` | Check initial shared defaults and deployment versions; follow the [shared policy upgrade procedure](#shared-user-rate-policy-updates) before using the exact shared-key control. |
| `business_deadline` / `cancellation_requested` | Follow the supported lifecycle/recovery path. A diagnostic read cannot expire a lease or release a reservation. |
| Inconsistent-state error | Use bounded reconciliation; do not guess replacement counters from diagnostics. |

No observed blockers means only that the sampled diagnostic gates were clear.
The coordinator still owns fenced cursor selection, credit funding, claim checks,
and attempt-start authorization. If ready work remains old with clear gates,
inspect coordinator ownership and the application's dispatch runner, connection
pool, and provider handler. The optional [metrics exporter](metrics-and-drills.md) supports bounded operational
observations with separate global authorization; it grants no execution authority.

## Provider outage

1. Have the application establish provider health using its own telemetry.
2. If new provider starts should stop, use audited partition pause under
   `SetPause`; ordinary pause refuses draining mode. Existing started calls may
   complete. Drain blocks admission while continuing accepted work, so it does
   not stop calls to an unavailable provider.
3. The application handles provider-client timeouts and returns its chosen
   generic outcome. If the handler never reports a result or exceeds its outer
   execution budget, preserve the started attempt for lease-safe recovery.
   A missing result does not prove the provider did no work.
4. Resume through supported desired-state controls after provider recovery and
   inspect rates, capacity, retries, and oldest sampled readiness again.

Related: [0064](../decisions/operations.md#decision-0064),
[0067](../decisions/operations.md#decision-0067),
[0070](../decisions/operations.md#decision-0070), and
[0079](../decisions/operations.md#decision-0079).


## Configure queue and mode transaction retries

Queue hold, queue weight and partition pause repositories accept explicit
`with_transaction_retry(pool, policy)` configuration under
[0098](../decisions/retries.md#decision-0098). The partition repository
shares that policy across pause and drain ports. Supply these adapters to the
existing management controls if desired; application authorization and trusted
audit identity remain unchanged. `new` stays single-attempt. Include database
waits and bounded backoff in application request/operation deadlines.

Each confirmed-abort retry reloads locked current state with the original scope,
desired value and actor/reason. A competing setter can make it a no-op or change
its audited before value. A lower current weight maximum can refuse the original
weight. Pause/resume still refuses draining mode; stop-drain still refuses paused
mode, while entering drain may replace paused. Read the returned current-state
outcome and audit rather than assuming the failed attempt's state was committed.

Only the desired control value and one successful audit change. Earned credit,
FIFO, capacity, rates and existing leases are preserved. An unavailable/unknown
commit error does not authorize a database retry; inspect current state and use
ordinary authorized desired-state operations to resolve it. Load validation
remains deferred under 0094.


## Configure provider policy transaction retries

Provider rate, provider concurrency and unstarted-capacity repositories accept
`with_transaction_retry(pool, policy)` under
[0099](../decisions/retries.md#decision-0099). Existing management controls
can use these adapters with their original independent permissions and trusted
actor/reason. `new` remains single-attempt; read-only policy inspection does not
retry. Include database waits/backoff in application request/operation deadlines.

Confirmed-abort retries retain the desired value and reload current policy under
the partition lock. A competing setter may produce a no-op or a new change with
a different actual before value/version. Only committed changes advance that
policy's version and audit; version exhaustion refuses rather than resetting it.

Rate changes retain the latest committed next slot and durable last-start bound,
using fresh database time. A start during backoff remains authorized and bounds
the new slot. Concurrency decreases preserve reservations above the new ceiling;
claims wait for capacity. Unstarted changes refuse values above current concurrency
or below current unstarted usage, including usage accepted during backoff. Inspect
the returned current-state outcome instead of assuming the aborted attempt's
limits still apply. These setters do not release leases/counters, alter FIFO or
credit, change user rates, or resample application job retry policy. Audited
repair retry configuration is covered in the [repair workflow](reconcile-and-delivery.md#configure-audited-repair-transaction-retries).


## Configure conditional retry-wake transaction retries

`PostgresRetryWakeRepository::with_transaction_retry(pool, policy)` adds explicit
known-abort retries under
[0100](../decisions/retries.md#decision-0100), including the scoped
port used by management. Keep exact-target authorization, the original observed
lifecycle version, scope and trusted actor/reason. Include database waits/backoff
in the application request budget; `new` remains single-attempt.

The adapter never refreshes the expected version. It repeats discovery and locked
scope/head/state/cancellation/deadline checks using fresh database time. Another
wake can make the command AlreadyReady; a claim or cancellation can make its
version stale. Inspect again before intentionally targeting a different cycle.
Only readiness and one successful audit change: held/paused gates, FIFO/credit,
attempts, counters and rate slots remain intact. Unknown commit errors do not
qualify for automatic retry; resolve through normal authorized inspection and
conditional commands without assuming an outcome or releasing reservations.

## Shared user-rate policy updates

The application library now provides `PostgresUserRateRepository` with separate
`UserRateRepository` and `UserRateInspectionRepository` ports under
[0102](../decisions/operations.md#decision-0102). Its independent HTTP constructors expose the exact shared-key routes below. Authorize the exact `UserRateKey`: a provider key includes
partition and user; a tenant key spans its providers; a namespace key spans its
tenants and providers. A partition grant does not imply either wider permission.
Keep partition initial intervals consistent before the first shared-row start.

Apply forward migrations, then upgrade all claim/start readers before enabling
setters. The anchor compatibility trigger supports old slot writers, but old
readers can refuse a changed interval and prevent progress. Do not enable updates
while relying on them. The setter changes an existing shared row only; `NotFound`
does not provision a policy or queue. No scope conversion or initial partition
policy edit is provided. A matching desired interval is a no-op without new audit.

Inspect the current interval, policy version, retained start anchor and slot.
Submit the validated interval with application-authorized actor and reason.
Changed policy increments its version and preserves the latest of database time,
committed slot and last start plus the new interval. A faster setting therefore
need not make a currently blocked head immediately due. A slower setting does not
revoke started work. An unstarted claim with the old version must decline and
redispatch; do not bypass its fenced start refusal or edit lease markers.

`user_start_interval` in dispatch diagnostics remains the partition's initial
default; `stored_user_start_interval` is the shared policy. A version-one mismatch
still signals inconsistent initialization. Explicit later versions supersede the
default and do not produce that mismatch blocker. Shared-rate time gates still
apply across participating partitions, independently of provider gates.

Use `with_transaction_retry` only with an explicit application policy if confirmed
aborts should retry. It reacquires the shared row and audits actual before values;
legacy `new` is single-attempt. Operation/pool/query budgets include backoff.
`Unavailable` is not proof that an unknown commit rolled back; inspect current
policy and application-owned audit evidence before resolving uncertain outcomes.
Do not infer execution authority from a policy read or manually pull its slot
forward. Version/timestamp bounds refuse the update without changing state.


Install `user_rate_inspection_router` for reads or explicitly install
`user_rate_management_router` for reads and updates, supplying an independent
`UserRateAuthorizer`. The corresponding OpenAPI profiles are `UserRateInspection`
and `UserRateManagement`. The GET and PUT paths are:

- `/v1/user-rates/namespaces/{namespace}/users/{effective_user}`
- `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/users/{effective_user}`
- `/v1/user-rates/namespaces/{namespace}/tenants/{tenant}/providers/{provider}/users/{effective_user}`

Percent-encode each opaque identifier as one segment. Inspect and set require
separate exact-target grants; write permission does not imply read permission.
For an authorized synthetic tenant key:

```sh
curl --fail-with-body -H "Authorization: Bearer ${USER_RATE_READER_TOKEN}" \
  "${MANAGEMENT_URL}/v1/user-rates/namespaces/sample/tenants/tenant/users/user"
curl --fail-with-body -X PUT \
  -H "Authorization: Bearer ${USER_RATE_OPERATOR_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"start_interval_us":"2000","reason":"maintenance"}' \
  "${MANAGEMENT_URL}/v1/user-rates/namespaces/sample/tenants/tenant/users/user"
```

Intervals and versions are decimal strings; required nullable anchor/slot fields
are RFC3339 timestamps. PUT returns `changed` or `already_in_requested_state`
with current policy. The body is closed and capped at 4096 bytes; actor and target
come from authentication/path, never JSON. Missing rows return 404 for both
operations. Version exhaustion is 409; invalid intervals/timestamp bounds are 400.
Authorization failure precedes body validation. All responses are non-cacheable.
The PostgreSQL-backed management tests exercise updates and no-op repeats
for all three scopes. See the [API checks](../../crates/wdrr-scheduler-management/README.md).
