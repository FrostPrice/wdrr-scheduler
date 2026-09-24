# Verification guide

Choose checks that exercise the changed behavior. Do not claim the planned
scheduler is implemented because the scaffold's current unit test passes.

## Current Rust scaffold

The repository currently has core value-contract tests and a public API
integration test, but no PostgreSQL integration harness. The
[`Rust` workflow](../workflows/rust.yml) is configured to run format, check,
test, and Clippy on pull requests targeting `main` and pushes to `main`; it
does not exercise database concurrency or production throughput. For Rust
changes, use the available toolchain to run:

```sh
cargo fmt --all -- --check
cargo check --all-targets
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
```

If using the repository's `devenv` environment, prefix each command with
`devenv shell --`. Report commands that could not run and why. If Clippy is
not installed locally, report that gap rather than treating a successful
format/check/test run as full CI parity.

## Evidence as milestones land

| Change | Evidence needed |
| --- | --- |
| Pure WDRR logic or policy | Deterministic reference-model scenarios and property checks for share, mixed costs, cursor/deficit persistence, sleeping queues, bounded scans, and progress past a blocked user |
| PostgreSQL admission or claim | Real PostgreSQL integration tests for uniqueness, FIFO, quotas, lock order, concurrent replicas, rate, and fencing |
| Worker/lifecycle transition | Attempt-start rate authorization across replicas and user scopes; failure injection before and after its commit; duplicate completion, lease takeover, expiry/cancel races, quarantine release, and outbox failure |
| Claim-to-attempt handoff | Race unstarted lease expiry with worker start, verify once-only permit release and WDRR credit recovery, exercise user-rate changes across providers, and measure bounded interference from a stalled worker; compare claim order with actual network starts |
| Redis cache or notification | Stale, lost, and unavailable cache paths with PostgreSQL-only progress |
| Administrative API | Authorization, audited mutations, idempotency, and inspection of a stuck queue |
| Performance or deployment | Representative sparse/dense active queues, provider-start slot utilization and gaps under eligible demand, claim latency, lock waits, database I/O, vacuum, and rolling replica loss; distinguish attempt markers from actual network starts |

Avoid assertions that merely restate the implementation. Use tests to prove
observable invariants and failure behavior. Keep fixtures synthetic and safe
for a public repository. Record the checks run and any remaining gap in the
change summary.

The `tests/wdrr_reference.rs` ring is deliberately small and in-memory. It
checks queue-local transitions and bounded scan continuation; it does not
prove PostgreSQL cursor persistence, FIFO head locking, rate authorization,
or crash recovery. Add real database tests for those paths when the claim
repository lands.

For public API changes, keep `tests/public_api.rs` compiling and extend it
when an application-facing composition path changes. This test uses only the
crate's exports; unit tests inside `src/` may exercise private details.

For documentation-only changes, check local links, headings, code fences,
and references against the current tree. Readability and consistency matter
more than running a Rust test unrelated to the change.
