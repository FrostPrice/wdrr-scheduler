# Concurrent resilience fixtures

Decision [0086](../../../docs/0086-concurrent-resilience-drills.md) adds three
ignored integration drills to `concurrent_resilience_postgres`. Each refuses
WDRR_TEST_DATABASE_URL and owns a disposable PostgreSQL 17 container. Each whole
drill, including setup, has a 60-second timeout. Run:

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test concurrent_resilience_postgres \
  -- --ignored --nocapture --test-threads=3
```

The [capture](concurrent-resilience-pg17.txt) records numeric fixture results,
without local compiler paths or backend identifiers. These are correctness
observations, not throughput benchmarks or deployment chaos evidence.

All drills admit two jobs for four initial users. A real ClaimWorker starts the
first user and gates its handler; another two worker slots dispatch while two
producers append three jobs apiece for the other users. Fault injection waits
until another handler has entered. Worker handlers return generic success after
a three-millisecond synthetic delay, except the gated victim. Handler timing is
five seconds, initial lease ten seconds, maximum lease twenty seconds and
handoff one second. Provider/user start intervals are one microsecond. Tests
bound active handlers and durable reservations by three. They check FIFO entry,
exact durable sequences, queue heads/counts, partition/global counters, drained
credit and one successful terminal outbox intent per job. JoinSets abort their
remaining futures on failure/timeout; disposable containers own durable cleanup.

## Started worker loss

Abort the gated worker future after its start marker commits and another user
enters a handler. Confirm cancellation returned, early started recovery does
nothing and the lease survives. Wait for PostgreSQL time to reach lease expiry,
then race two bounded retry reapers. Exactly one job must be returned; a repeat
is empty and final audit count is one. A local test dispatch mutex holds the
lane while checking that the old token is stale, before the eventual retry can
record a later success. The recovered head starts attempt two before its FIFO
successor. Fourteen jobs finish with fifteen authorized attempts and fourteen
terminal outbox intents. No fixture write shortens the job lease.

Future cancellation models a vanished worker without a returned external result.
It does not prove provider cancellation or absence of external effects. Same-job
retry may repeat execution; application/provider idempotency remains necessary.

## Coordinator takeover

Cache a provisional candidate and the initial coordinator fence. During concurrent
work, tell the local dispatch loop to use the next owner and wait for acknowledgement
that the old dispatch operation has returned. Scope a fixture expiry write to the
partition and old owner, then acquire/renew the new coordinator through the normal
port. The next fence must increase; preparation and claim with old authority must
refuse. Transient writer-lock refusals are retried under the outer time bound.
Release the original current-token handler and require successful completion.
All fourteen jobs finish with no started-retry audit. This deliberately injected
coordinator expiry does not model orchestration, wall-clock failover latency or
loss of PostgreSQL itself.

## Writer connection interruption

A dedicated writer pool (one connection, fixed synthetic application name)
attempts admission while a control transaction holds the partition row lock.
A separate two-connection control pool identifies a waiting backend in the
fixture database with that exact application name and terminates only its PID.
The interrupted admission must return sanitized Unavailable. Release the lock,
let the writer pool reconnect, retry the exact NewJob input and require Accepted,
then AlreadyPresent. The new queue allocator must remain two. Release the gated
worker; all fifteen jobs complete with fifteen terminal outbox intents and no
started-retry audit. Other foreground writes may briefly wait on the injected
lock, but only the dedicated test backend is terminated.

The blocked admission cannot commit before termination. This does not establish
ambiguous-commit recovery, full PostgreSQL outage/failover, network partition or
provider connectivity behavior. Real applications must still resolve uncertain
admissions using stable IDs. Events remain unpublished: publication transport and
consumer idempotency are outside these drills. Larger sustained-load fault
profiles and deployment-specific restore/chaos acceptance remain separate work.

The PostgreSQL 17.11 capture completed all three drills with 43 successful jobs,
44 authorized attempts and 43 terminal outbox intents. The worker-loss drill
produced exactly one started retry audit; the other drills produced none. All
ten existing durable-dispatch checks also passed against isolated PostgreSQL
fixtures. Workspace all-target Clippy, formatting and changed documentation links
passed. Hosted CI and deployment acceptance remain separate evidence.
