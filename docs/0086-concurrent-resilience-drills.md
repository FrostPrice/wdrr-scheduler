# 0086 — Concurrent resilience drills

Status: Implemented test-only validation package.

## Context and decision

Decision 0080 covers isolated recovery fixtures and 0085 covers finite durable
claim validation. Add bounded concurrent admission/ClaimWorker drills on a
separate capability branch from main, without changing production contracts.

## Acceptance checklist

- [x] Abort a handler future after committed attempt start while other workers
      and admissions progress; retain its lease until database-time expiry,
      recover once to retry-wait, reject the old token and finish FIFO safely.
- [x] Hand a live partition to a new coordinator during concurrent work; reject
      old preparation/claim authority while a current-token worker still finishes.
- [x] Terminate only a named test writer backend during a blocked admission,
      reconnect and retry identical input without quota, sequence or event growth.
- [x] Recount queue/partition/global state and terminal/outbox history, verify
      bounded capacity, per-user FIFO and once-only retry recovery under load.
- [x] Capture commands/results and relevant regressions, and record limitations.

## Fault boundaries and consequences

All drills refuse an existing test database and own disposable PostgreSQL 17
containers. Worker future cancellation models process loss after authorization;
it does not prove provider cancellation, exactly-once execution or a known
external result. Started retry recovery waits for natural database-time lease
expiry and preserves stable job identity. Coordinator expiry may be injected by
a scoped fixture write, as in 0080; production takeover uses the normal fenced
ports. Connection termination targets one dedicated application-name/PID in the
fixture database. It models client connection loss before commit, not database
restart, network partition, failover or ambiguous-commit coverage. Same-ID retries
remain required for uncertain real commits. No production SLO is established.

Related: [0080](0080-operational-metrics-and-recovery-drills.md),
[0037](0037-started-lease-retry-recovery.md),
[0026](0026-postgres-coordinator-lease.md),
[0028](0028-fenced-postgres-claim.md),
[roadmap](0003-implementation-plan.md).

## Interrupted successful completion and reconnect

- [x] Give a real worker a dedicated success-completion pool; terminate only its
      named backend while a control lock blocks completion before any commit.
- [x] Verify the worker reports completion Unavailable after its success result,
      retaining the started lease, FIFO head and unpublished terminal intent count.
- [x] Reconnect and complete using the original StartedAttempt/event, then close
      that pool and race matching replays through fresh connections. Require the
      same delivery/version and no handler replay, quota release or event growth.
- [x] Run foreground admission/worker regressions, capture results and document
      limits. Known pre-commit interruption plus post-commit replay does not prove
      an actual lost-commit-acknowledgement or database failover scenario.

## Committed completion with a suppressed response

- [x] Wrap the real success-completion port in a test-only adapter that commits,
      records its receipt for the controller and returns Unavailable to the worker.
- [x] Verify the same worker error as pre-commit loss can accompany a succeeded
      job with cleared lease, one attempt/outbox intent and released reservations.
- [x] Retry through fresh connections with the original attempt/event; require
      matching delivery/version, no handler replay and no recovery transition.
- [x] Run existing drills/dispatch regressions, capture results and state the
      boundary: response suppression models ambiguity at the repository port,
      not an actual PostgreSQL protocol acknowledgement loss or failover.
