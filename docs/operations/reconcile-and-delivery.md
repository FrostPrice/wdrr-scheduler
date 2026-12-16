# Reconcile durable state and inspect delivery backlog

## Bounded detect, repair, and recheck

1. Authorize the exact operation and scope. Queue checks, partition checks, queue
   repairs, and partition counter repairs have independent permissions. Global
   capacity uses separate `CapacityAuthorizer` check/repair permissions for the
   entire database. Partition and outbox credentials do not imply global repair.
2. Request a bounded report with `limit` from 1 to 1000:

   ```sh
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/reconciliation?limit=100"
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/partitions/sample/tenant/provider/queues/user/reconciliation?limit=100"
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/capacity/reconciliation?limit=100"
   ```

   Use the credential for each operation. These checks include the lookahead in
   incomplete observed job counts and return null exact counter matches. That
   differs from eligibility diagnostics, whose lookahead is not classified.
   An incomplete observation cannot certify consistency or supply corrections.
   If more than 1000 active jobs need verification, use an application-owned
   operational plan; the HTTP API will not perform an unbounded recount.

3. For a complete mismatch, request the repair-enabled constructor's matching
   command with reason and budget only. The repository locks and recounts again;
   a prior read is never repair input. For example, with independent global
   repair authorization:

   ```sh
   curl --fail-with-body -X POST \
     -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     -H 'Content-Type: application/json' \
     --data '{"limit":100,"reason":"operator-verified-drift"}' \
     "${MANAGEMENT_URL}/v1/capacity/repair"
   ```

   Queue repair is `POST .../queues/user/repair`; partition counter repair is
   `POST .../repair-counters`. Bodies accept neither actor nor correction values.
   Authenticated actors and actual before/after corrections audit atomically.
   `repaired` reports the actual correction; `already_correct` adds no audit.
   `409 incomplete` or `exceeds_limits` commits no correction. Resolve the budget
   or policy issue separately rather than changing active rows to force success.

4. Recheck the repaired scope. Inspect related scopes separately: queue repair
   corrects head/count together, partition repair corrects its counters, and
   global repair changes only global pending capacity. One repair does not prove
   other counters or FIFO heads correct. Queue head changes reset WDRR credit;
   count-only corrections preserve it. Global repair's singleton lock may delay
   admission and terminal transitions across partitions, so schedule it as an
   administrative operation with application-owned request/lock timeouts.

## Outbox backlog and missing downstream updates

1. Inspect exact-job delivery metadata if the issue concerns one authorized job.
   Lifecycle success and publication are different durable facts; body-free
   delivery pages show publication/claim state without authorizing publication.
2. For a cross-partition issue, obtain independent `OutboxAuthorizer` permissions
   for health and unpublished pages:

   ```sh
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/outbox/health?limit=100"
   curl --fail-with-body -H "Authorization: Bearer ${MANAGEMENT_TOKEN}" \
     "${MANAGEMENT_URL}/v1/outbox/unpublished?limit=50"
   ```

3. Record `complete`, `ready_to_claim`, `not_yet_eligible`, `claimed` and
   `generation_exhausted`. The four counts must add up to `sampled_count`.
   A nonzero `not_yet_eligible` means reusable unclaimed deliveries have future
   creation times. Check database clock alignment after failover and sample
   again as database time advances. A zero ready count in an incomplete
   oldest prefix does not prove publisher idleness.
   Page continuation requires both timestamp and ID, preserving microseconds;
   use the returned pair and URL-encode it. A full-page hint may lead to an empty
   page. Concurrent publication changes page membership.
4. Check the application's continuous publisher runtime, transport connectivity,
   configured dispatch timeout/retry delays, and consumer idempotency. Publication
   happens outside transactions; uncertain acceptance may retry the same delivery
   ID. Claims expire and can be taken over through normal fenced publication.
5. A generation-exhausted delivery needs an application-owned escalation. No HTTP
   replay, claim-reset, publication acknowledgement, or generation-reset control
   is implemented. Do not edit delivery claims to manufacture progress.
6. Reinspect after restoring the application publisher/transport and confirm
   downstream deduplication. Counter repair does not publish events or recreate
   missing application state.

Related: [0057](../decisions/operations.md#decision-0057),
[0058](../decisions/operations.md#decision-0058),
[0076](../decisions/management.md#decision-0076),
[0077](../decisions/management.md#decision-0077), and
[0078](../decisions/management.md#decision-0078).


## Configure publication transaction retries

`PostgresOutboxDispatcher::with_transaction_retry(pool, policy)` optionally adds
bounded retries for confirmed PostgreSQL aborts under
[0097](../decisions/retries.md#decision-0097). `new` stays single-attempt.
Applications supply total attempts, bounded backoff and a jitter source. Claim
and acknowledgement use independent budgets; include both waits and publisher
time in the runtime dispatch timeout and choose the publication lease accordingly.

The publisher runs once after a committed claim in one dispatch. An ack retry
retains that delivery ID and generation. Expiry/takeover can return LeaseLost;
ack exhaustion can return Unavailable after transport acceptance. These results
do not undo publication. Normal later dispatches can redeliver the stable ID after
claim expiry; keep consumer deduplication. Unknown commits and transport failures
do not trigger this database retry loop. Dropping an ack backoff retains the
committed claim until normal expiry, without another publish in that call.


## Configure audited repair transaction retries

Head-only, atomic queue and counter repair repositories accept explicit
`with_transaction_retry(pool, policy)` under
[0101](../decisions/retries.md#decision-0101). The counter repository covers
partition and global commands independently. Applications still authorize the exact
repair target; global capacity permission is independent of partition/queue grants.
`new` stays single-attempt. Include writer-lock waits and backoff in the application
operation deadline and keep the original verification budget.

Each confirmed-abort retry locks and recounts current durable membership. A
competing repair may make it AlreadyCorrect; subsequent admission may exceed the
original budget and return Incomplete. New policy limits can refuse a recount.
Head-only repair still refuses count mismatch. These outcomes create no repair
audit, and no previous read/report or aborted attempt supplies correction values.

A successful retry audits actual locked before/after values with the original
actor/reason. Head changes clear credit/funded visit; count-only queue corrections
retain them. Partition/global commands change only their own counters. Jobs,
leases, rates, allocators, modes, other scopes and outbox remain intact. Unknown
commit errors do not qualify for automatic retry; inspect/recount normally without
assuming a correction was rolled back. The
[writer coverage audit](../decisions/retries.md#decision-0101-production-writer-coverage-audit)
records all current adapter boundaries and single-attempt exclusions.
