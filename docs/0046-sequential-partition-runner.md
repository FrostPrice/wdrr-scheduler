# 0046 — Sequential partition claim and worker runner

Status: Accepted implementation slice.

## Context

The bounded [partition dispatch step](0045-partition-dispatch-step.md) and
[single-claim worker](0044-claimed-job-execution.md) require application
orchestration to poll, resume bounded scans, and avoid claims without a ready
worker.

## Decision

`PartitionRunner` operates one worker lane for one partition. The caller
supplies the PostgreSQL-backed dispatch and worker adapters, a worker ID, a
token source that returns a fresh globally unique token on every call, and
positive dispatch timeout and poll delays. The dispatch timeout must be less
than the coordinator lease. A timed-out dispatch may have committed a claim;
the next iteration always uses a new token and expired handoff recovery owns
any abandoned lease.

The runner dispatches again only after the current `ClaimWorker` returns.
`Continue` resumes promptly, with a bounded number of immediate continuations
before an idle delay so blocked active queues do not cause an unbounded busy
loop. Empty or rate-blocked scans use the idle delay; coordinator contention,
capacity contention, partition unavailability, and transient database errors
use the retry delay. Inconsistent durable state stops the runner. A worker
error stops the lane and leaves any durable lease for recovery.

A Tokio watch signal stops polling between dispatches or after the current
worker completes. If shutdown is observed after a claim returns and before
worker execution, the runner [declines the unstarted claim](0054-shutdown-after-claim.md)
and exits. The runner does not cancel a provider call on shutdown.
The worker bounds the handler call with its request timeout; database calls
need operational connection and query timeouts configured by the application.

## Consequences

The runtime now provides a continuous, sequential claim and worker loop.
Applications may run multiple independent lanes when they supply ready worker
identities and unique coordinator identities. PostgreSQL remains the source of
truth for fairness, capacity, rate, and leases. There is no bundled process,
worker pool, wake-hint channel, token generator, recovery service loop, or
deployment timing default. Milestone 0 still owns numeric operational values.
