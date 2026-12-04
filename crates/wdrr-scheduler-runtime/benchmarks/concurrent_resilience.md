# Concurrent resilience fixtures

Decision [0086](../../../docs/0086-concurrent-resilience-drills.md) adds five
ignored integration drills to `concurrent_resilience_postgres`. Each refuses
WDRR_TEST_DATABASE_URL and owns a disposable PostgreSQL 17 container. Each whole
drill, including setup, has a 60-second timeout. Run:

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test concurrent_resilience_postgres \
  -- --ignored --nocapture --test-threads=3
```

The [initial three-drill capture](concurrent-resilience-pg17.txt) records numeric fixture results,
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

The initial PostgreSQL 17.11 capture completed three drills with 43 successful jobs,
44 authorized attempts and 43 terminal outbox intents. The worker-loss drill
produced exactly one started retry audit; the other drills produced none. All
ten existing durable-dispatch checks also passed against isolated PostgreSQL
fixtures. Workspace all-target Clippy, formatting and changed documentation links
passed. Hosted CI and deployment acceptance remain separate evidence.

## Interrupted successful completion and reconnect

The fourth drill uses a dedicated success-completion pool for the gated victim.
The initial attempt starts normally through the application writer pool. After
another user's handler enters, a separate two-connection control pool holds the
global capacity row lock. Releasing the victim's gate lets its handler return
success; the real completion transaction then blocks before it can change state.
The controller terminates only the waiting backend named
`resilience_interrupted_completion` in this fixture database. The worker must
return `ClaimExecutionError::Success(Unavailable)`.

Before releasing the lock, a read through the separate control pool verifies the
original job is still leased with its token, one attempt, no outbox intent, and
FIFO head one with pending count two. The controller releases the lock and
retries completion with the original StartedAttempt and event through the
reconnected pool. It must return Completed once. That pool is then closed, and
two matching completion requests race through a new two-connection pool. Both
must return AlreadyCompleted with the original delivery ID and transition
version. The job must remain succeeded with one attempt and one outbox intent.
Other users continue their normal admission and worker paths; the final recount
requires fourteen jobs, fourteen attempts and fourteen terminal outbox intents,
with no started-retry audit and no additional handler call.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test concurrent_resilience_postgres \
  interrupted_success_completion -- --ignored --nocapture
```

The [completion reconnect capture](concurrent-completion-reconnect-pg17.txt)
records the result. Holding the lock deliberately makes the interrupted request
pre-commit. Closing the pool after receiving Completed tests durable replay
through fresh connections; it does not inject an acknowledgement lost after
commit. Application ownership of retaining a known success result and replaying
its completion remains explicit. PostgreSQL failover, actual ambiguous commits
and provider effects are separate acceptance scenarios.

After integrating the merged 0085 validation work, all four resilience drills
and all twelve durable-dispatch checks passed on PostgreSQL 17.11. The four
resilience fixtures completed 57 jobs with 58 authorized attempts and 57 terminal
outbox intents, including exactly one started retry audit. Workspace all-target
Clippy, formatting and changed Markdown links also passed. These remain fixture
results rather than deployment failover or actual lost-acknowledgement evidence.

## Committed success with an unavailable response

The fifth drill wraps the real PostgreSQL success-completion repository in a
small test-only SuccessCompletionRepository adapter. The inner transaction must
return Completed; the adapter sends its delivery/version receipt only to the
fault controller, then returns Unavailable to ClaimWorker. The worker receives
Success(Unavailable), just as it did in the pre-commit interruption drill, while
the job is already succeeded with a cleared lease, one attempt, and one terminal
outbox intent. Counter recounts must agree with active jobs during foreground
admission and worker activity.

The fault controller closes the original completion pool and races two matching
completion requests through fresh connections using the original attempt/event.
Both must return AlreadyCompleted with the withheld receipt's delivery/version.
Started lease recovery must find no work, and the final recount requires fourteen
successful jobs, fourteen attempts, fourteen terminal outbox intents and no retry
audit. Handler-entry assertions prohibit executing the original job again.

```sh
env -u WDRR_TEST_DATABASE_URL \
  cargo test -p wdrr-scheduler-runtime --test concurrent_resilience_postgres \
  committed_completion_with_suppressed -- --ignored --nocapture
```

The [committed response-loss capture](concurrent-committed-response-loss-pg17.txt)
records the result. The controller's out-of-band receipt establishes which side
of the commit boundary was injected; it is not information delivered to the
worker. This models ambiguous completion errors at the repository-port boundary,
without dropping PostgreSQL protocol traffic or claiming real network/failover
coverage. Together the two completion drills show why Unavailable alone cannot
establish whether a lease remains active. Applications resolve durable state or
repeat an idempotent completion, without replaying the handler just to resolve
that storage outcome. ClaimWorker/completion-port Rustdoc now states this
existing uncertainty explicitly; runtime behavior and signatures are unchanged.

All five resilience drills and twelve durable-dispatch checks passed on
PostgreSQL 17.11 after this extension. The resilience runs completed 71 jobs with
72 authorized attempts, 71 terminal outbox intents and one started retry audit.
Workspace all-target Clippy, formatting, doctest checks and changed Markdown
links also passed. Response suppression is confined to the test adapter; the
production changes only clarify Rustdoc and add no runtime behavior or API change.
