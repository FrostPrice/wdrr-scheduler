# Partition management contract checks

Rust DTOs and shared Utoipa/Axum registrations generate the OpenAPI 3.1 snapshot
[`openapi.json`](../crates/wdrr-scheduler-management/openapi.json). Treat Rust as
the edit source and regenerate both the snapshot and collection.
The local v3 collection covers 31 operations through 164 requests, including
delivery continuation/empty pages, empty-queue diagnostics, inspect/wake/repeat,
scoped detect/repair/recheck, and exact shared user-rate workflows. It contains
105 rejection cases and currently runs 718 assertions against the isolated fixture.
Its shared assertions validate status, response schemas, non-cacheable JSON,
Bearer challenges, and absence of payloads or mutation tokens.

Regenerate OpenAPI from Rust, derive requests/fixture assertions using Python
3's standard library, then lint with Postman CLI:

```sh
cargo run -p wdrr-scheduler-management --example export_openapi -- --write
python3 scripts/generate-management-collection.py
cargo run -p wdrr-scheduler-management --example export_openapi -- --check
python3 scripts/generate-management-collection.py --check
postman spec lint crates/wdrr-scheduler-management/openapi.json --issueType=syntax
postman collection lint postman/collections/partition-management
```

Run the collection against the loopback HTTP fixture and PostgreSQL:

```sh
python3 scripts/check-management-contract.py
```

This requires Cargo, Postman CLI, and Docker, or a dedicated disposable database
provided through `WDRR_TEST_DATABASE_URL`. The fixture applies migrations and
inserts synthetic partition/job rows, a future retry at lifecycle version three,
an empty user queue, and two delivery observations. It prints an ephemeral
loopback address;
closing stdin shuts down HTTP and drops its owned container. The script starts
and stops it automatically, supplies synthetic operator/reader credentials at
runtime, and disables Postman cloud reporting. Collection credentials are empty
by default. No workspace login, creation, or publication is required.

Requests set repeatable fixture values: pause/drain/hold off, queue weight two,
provider spacing 1000 microseconds, concurrency two, and unstarted cap one.
Use the dedicated fixture; this is a mutation collection. Production applications
provide their own identity policy, credentials, target variables, and hosting.
The PostgreSQL HTTP tests separately exercise changed/no-op audit behavior,
policy conflicts, invalid/oversized bodies, forbidden operations, and missing
resources, plus scoped job/history access and delivery publication states.

The delivery requests pass the first page cursor through `deliveryCursor` to the
next request, assert that the exact final page ends continuation, and check an
empty page after the maximum version. Wrong-user/provider and missing-job reads
return 404; noncanonical cursors return 400. Job routes are enabled explicitly
by the fixture through `partition_management_router_with_job_lifecycle`.
The job inspection response supplies `retryTransitionVersion` to the wake and
repeat requests. Assertions verify readiness changes once, lifecycle/lease state
stays unchanged, stale versions return 409, and read-only credentials cannot
perform the override. Each script run starts a fresh fixture for this flow.

Verified locally with Postman CLI 1.75.0: 121 HTTP requests and 533 assertions passed
against the real Axum/PostgreSQL fixture. Syntax and collection lint passed with
no issues. This CLI version has no `postman status` command; governance lint
requires login, so these checks use local syntax/schema validation and live HTTP
assertions without publishing resources.

The collection generator uses explicit workflow order rather than JSON object
order. Its schema adapter keeps 3.1 null unions and reference constraints and
removes OpenAPI-specific integer format annotations while retaining integer types
and numeric bounds for the older validator. The empty-queue request validates
that a required head field may be null. The generator's `--check` mode verifies
owned request files and shared metadata in a temporary directory without editing
the repository; both artifact checks run in CI without publishing resources.

The lifecycle-enabled fixture also inserts a due second FIFO item. After retry
inspection/wake checks, cancellation terminalizes the original head and expiry
terminalizes the due item. Repeats validate stable delivery identities; separate
reader, missing-credential, actor-spoof, wrong-user, and competing-terminal checks
exercise both commands. Event encoding and limits remain fixture/application
configuration; request bodies contain only the audit reason.

The fixture composes the separate global outbox router with the lifecycle router
and supplies independent synthetic global/page/health credentials at runtime.
Two equal-time pre-epoch keys exercise lossless timestamp/ID continuation.
Claimed and exhausted oldest deliveries plus the lifecycle-created events make
incomplete and complete health samples observable. Assertions check chained
pages, empty continuation, sample completeness, absence of claim generations,
and denial of partition credentials and mismatched global permissions.

The reconciliation-enabled fixture also has a held user FIFO with deliberately
incorrect head/count and a partition pending-count discrepancy. After the
existing job and outbox workflows, bounded checks expose that drift and
incomplete exact-match flags. Budget-one repairs are refused; full-budget
repairs report actual before/after values. Rechecks verify consistency and
repeats return no-ops. Reader credentials cannot repair, and requests cannot
supply actor identities or correction values. The PostgreSQL HTTP tests also
verify audit rollback, credit preservation, policy refusal, and lock-wait recounts.

The global capacity fixture adds its own capacity router and independent
`capacityReaderToken`/`capacityOperatorToken` credentials. After scoped repairs,
the collection detects global drift, observes incomplete null matches, refuses
an insufficient repair budget, repairs with actual before/after values, rechecks,
and repeats as a no-op. Partition/outbox credentials and mismatched capacity
permissions are denied; actor/correction fields and invalid budgets are refused.
PostgreSQL HTTP tests separately verify authenticated global audit, concurrent
no-ops, rollback, policy refusal, read-only checks, and a locked-writer recount.

The eligibility router adds independent exact-partition inspection. Before
lifecycle commands, a limit-one sample verifies partial-prefix counts and a
non-null readiness age. After scoped/global repairs, the held remaining queue
verifies complete blocker counts and null eligible age. Duplicate/unknown/invalid
query values and global-only credentials are refused. The collection checks the
new schema while PostgreSQL tests verify shared-rate scopes, corrupt lookahead,
read-only behavior, and bounded sparse/dense query plans.

The fixture also installs the separately authorized metrics router. Supply its
independent `metricsToken`; existing reader/outbox tokens are denied, and no
scrape query override is accepted. The generated runner now handles text 0.0.4
success responses as well as existing JSON schemas/errors. Assertions validate
HELP/TYPE metadata, unique finite samples, fixed aliases, explicit incomplete
outbox state, held-queue eligibility, and zero local recovery observations in
this fixture. The separate recovery_drills tests wire the same local counters to
real recovery runners and verify transitions, failures, and timeouts.


Shared user-rate workflows inspect, update from 1000 to 2000 microseconds, repeat
and inspect again for namespace, tenant and provider user keys. They retain a
synthetic start anchor, verify decimal policy versions, and reject reader writes,
writer reads, partition/global credentials, forbidden or absent targets, actor
spoofing and noncanonical intervals. Additional requests distinguish authorized
oversized bodies (413), denied oversized bodies (403), missing credentials (401)
and missing JSON content type (415). The server checks three exact-key audit
records with the authenticated actor and actual before/after values on shutdown.
Runtime-only `userRateReaderToken` and `userRateOperatorToken` are separate from
all existing credentials; committed values remain empty. This is real loopback
HTTP against disposable PostgreSQL, with cloud reporting disabled, not a mock
or a load test.
