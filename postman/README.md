# Partition management contract checks

The authoritative contract is
[`openapi.json`](../crates/wdrr-scheduler-management/openapi.json).
The local v3 collection covers twelve operations, delivery continuation/empty
pages, and ten rejection cases.
Its shared assertions validate status, response schemas, non-cacheable JSON,
Bearer challenges, and absence of payloads or mutation tokens.

Regenerate requests, fixture inputs, and assertions using Python 3's standard
library, then lint with Postman CLI:

```sh
python3 scripts/generate-management-collection.py
postman spec lint crates/wdrr-scheduler-management/openapi.json --issueType=syntax
postman collection lint postman/collections/partition-management
```

Run the collection against the loopback HTTP fixture and PostgreSQL:

```sh
python3 scripts/check-management-contract.py
```

This requires Cargo, Postman CLI, and Docker, or a dedicated disposable database
provided through `WDRR_TEST_DATABASE_URL`. The fixture applies migrations and
inserts synthetic partition/job rows and two delivery observations. It prints an ephemeral loopback address;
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
by the fixture through the `_with_jobs` constructor.

Verified locally with Postman CLI 1.75.0: 25 HTTP requests and 106 assertions passed
against the real Axum/PostgreSQL fixture. Syntax and collection lint passed with
no issues. This CLI version has no `postman status` command; governance lint
requires login, so these checks use local syntax/schema validation and live HTTP
assertions without publishing resources.
