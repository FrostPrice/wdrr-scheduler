# 0054 — Shutdown after a fenced claim

Status: Accepted implementation slice.

## Context

The [sequential partition runner](0046-sequential-partition-runner.md) checks
its shutdown signal before dispatch. Dispatch may then commit an unstarted
claim while shutdown is requested. Starting the handler after that request
extends shutdown even though the job has not begun external work.

## Decision

After dispatch returns a claim, the runner checks the shutdown signal again.
When shutdown is observed, it calls the fenced
[prestart decline](0030-prestart-decline.md) adapter for that claim and exits
without starting the worker. A successful decline releases the unstarted
reservation and refunds eligible WDRR credit. Stale leases and claims already
affected by cancellation retain their existing fenced lifecycle paths.

An error from decline stops the runner with a worker error. The durable lease
then remains subject to bounded expiry recovery. A timed-out dispatch still
has an uncertain claim outcome and uses its existing recovery path. The runner
continues to wait for a worker whose attempt has already started; its handler
call remains bounded by the configured handler timeout.

## Consequences

Shutdown observed between a returned claim and worker execution avoids a new
provider call. A request arriving after the second signal check can still
race with attempt start. Applications must configure database call timeouts
for a bounded shutdown wait during decline.

This changes orchestration only. PostgreSQL remains authoritative for lease,
reservation, cancellation, and credit transitions.
