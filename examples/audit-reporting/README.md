# Application-owned audit reporting reference

This example sends retained scheduler audit records to a separate PostgreSQL
reporting database through the [0107](../../docs/0107-durable-audit-reporting.md)
ports. The [command](../../crates/wdrr-scheduler-runtime/examples/audit_reporting.rs)
owns credentials, pools, explicit limits and shutdown. Its
[sink](../../crates/wdrr-scheduler-runtime/examples/support/audit_sink.rs) is
application code, not a backend selected by the scheduler library. No HTTP
authorization surface or default reporting client is installed.

Reporting carries existing audit actions, scoped identities, actor/reason and
recorded corrections. It is not a complete admission/provider-execution trace.
Payloads, job lease tokens and outbox bodies are excluded. Reporting must have
independent application authorization and protected read access; existing
partition/job/outbox/metrics permissions do not authorize whole-source export.
The local command assumes a trusted operator and authenticated database roles.
An actor environment variable records identity; it does not authenticate one.

## Stores, durability and permissions

Provision separate disposable databases for the reference, or application-owned
stores with their own credentials in a deployment. Identical URL strings are
refused for export. URL aliases can still identify one database: provisioning
must establish actual isolation. URLs are neither logical source identities nor
sink authentication. Never put credentials in committed configuration or logs.

The source migration captures every new audit transactionally, even before a
reporter runs. It takes an audit writer barrier, freezes historical backfill and
adds retained delivery metadata. Coordinate quiescence, lock/statement budgets
and grants before writers resume. Follow the
[migration guide](../../.github/agent-guides/migrations.md); upgrade is not a
zero-pause or zero-storage-cost operation. `migrate-source` runs normal SQLx
migration history/checksums and never resets receipts or historical progress.

Applications create roles and choose their schema. For the reference `public`
schema, an exporter needs these source privileges after migration:

```sql
GRANT USAGE ON SCHEMA public TO source_exporter;
GRANT SELECT ON scheduler_audit, scheduler_audit_reporting_state,
    scheduler_audit_reporting_deliveries TO source_exporter;
GRANT INSERT (audit_id), UPDATE (generation, lease_expires_at, published_at)
    ON scheduler_audit_reporting_deliveries TO source_exporter;
GRANT UPDATE (backfill_after_audit_id, backfill_complete)
    ON scheduler_audit_reporting_state TO source_exporter;
```

Use a separate trusted configurator for `configure`: SELECT and UPDATE of source/
destination binding, INSERT into audit and the trigger-required ledger grants.
The migration/schema owner runs `migrate-source`. Every existing audit-writing
role additionally needs INSERT(audit_id) and SELECT(audit_id) on the new ledger;
missing grants roll back its entire audit/domain transition. No job/queue/rate
write privilege is needed for the exporter.

Run `init-sink` with the reporting schema owner. The runtime reporting role needs
only USAGE on its schema and INSERT/SELECT on `application_audit_records`:

```sql
GRANT USAGE ON SCHEMA public TO reporting_writer;
GRANT INSERT, SELECT ON application_audit_records TO reporting_writer;
```

Do not grant that role UPDATE or DELETE. Give reporting consumers independent
SELECT access only when authorized. The example's initialization DDL is explicit
and repeatable, not schema-drift repair or a production sink migration framework.
Applications own versioned sink migrations, credentials, read authorization,
backups, physical durability and sink retention. No sink cleanup is supplied.

The sink transaction inserts `(source_id, audit_id)` with schema version, exact
Unix microseconds and opaque version-one bytes. A duplicate compares all immutable
metadata/body and performs no UPDATE; differences return Conflict. It accepts
version one only. Normal records may have dates before Unix epoch. Acceptance
waits for COMMIT with `synchronous_commit=on`; application PostgreSQL fsync,
replication, availability and restore policies remain application responsibilities.
Concurrent schema owners/restore tools must not mutate accepted rows during export.

## Explicit command configuration

Build once, then run the executable. The following are synthetic local reference
settings, not sizing advice, SLOs or library defaults. Supply your provisioned URLs
and use the appropriate role for each command.

```sh
cargo build -p wdrr-scheduler-runtime --example audit_reporting
export WDRR_SOURCE_DATABASE_URL='postgres://postgres:synthetic-only@127.0.0.1:54541/synthetic'
export WDRR_REPORTING_DATABASE_URL='postgres://postgres:synthetic-only@127.0.0.1:54542/synthetic'
export WDRR_REPORTING_POOL_CONNECTIONS=2
export WDRR_REPORTING_CONNECT_TIMEOUT_MS=3000
export WDRR_REPORTING_DB_TIMEOUT_MS=10000
export WDRR_AUDIT_SOURCE_ID=synthetic-source
export WDRR_AUDIT_DESTINATION_ID=synthetic-reporting
export WDRR_REPORTING_ACTOR=synthetic-operator
export WDRR_REPORTING_REASON=synthetic-enable
export WDRR_REPORTING_BACKFILL_LIMIT=2
export WDRR_REPORTING_RECORD_BYTES=65536
export WDRR_REPORTING_LEASE_MS=10000
export WDRR_REPORTING_OPERATION_TIMEOUT_MS=2000
export WDRR_REPORTING_BUSY_MS=10
export WDRR_REPORTING_IDLE_MS=20
export WDRR_REPORTING_RETRY_MS=30

target/debug/examples/audit_reporting migrate-source
target/debug/examples/audit_reporting init-sink
target/debug/examples/audit_reporting configure
target/debug/examples/audit_reporting once
target/debug/examples/audit_reporting run
```

`migrate-source` and `configure` require the source URL; `init-sink` requires only
the reporting URL. All three need the explicit pool/connection/DB timeout values.
`configure` additionally needs logical identities and trusted actor/reason. It
audits once; matching repeats are no-ops and conflicting identities are refused.
`once`/`run` need both URLs, logical identities and all seven reporting limits/
timings, but do not require actor/reason. They do not initialize or configure stores.
Source writes use the legacy single-attempt constructor; applications may explicitly
choose the library's known-abort transaction retry policy when composing their host.

Pool connections are positive u32. Connection/acquisition/pool-close timeouts are
positive milliseconds; DB statement timeout is 1–2147483647 ms and also bounds the
whole migration/initialization/configuration operation. Backfill is 1–1000 records,
body cap 1–1048576 bytes, and the positive lease is at most 24 hours. Operation
timeout must be positive and shorter than the lease; busy/idle/retry delays must
all be positive. Invalid/missing configuration is refused. No environment values,
audit IDs, actors, reasons or bodies are printed. Output reports fixed status only.

Each step commits at most one historical backfill prefix, then attempts one
claim/store/ack. Earlier commits survive later failure. `once` finding no current
claim does not establish completed delivery or completed drain. `run` polls with
explicit delays. SIGINT/Ctrl-C and Unix SIGTERM stop new steps and drain the current
bounded step; both pool closes are attempted with a bound. Forced termination or
an uncertain sink result leaves source intent available for replay after expiry.

## Failure, replay and restore

Inspect source state with an authorized credential. Use the singleton checkpoint
and a bounded delivery prefix, not an unbounded audit dump:

```sql
SELECT source_id, destination_id, backfill_after_audit_id,
       backfill_through_audit_id, backfill_complete
FROM scheduler_audit_reporting_state WHERE singleton;
SELECT audit_id, generation, lease_expires_at
FROM scheduler_audit_reporting_deliveries
WHERE published_at IS NULL ORDER BY audit_id LIMIT 20;
```

The cursor covers only frozen pre-upgrade history. New audits use transactional
capture, so later commits with lower IDs remain deliverable. A partial prefix,
complete historical backfill or idle claim is not a full-delivery proof. Live
leases and exhausted generations may leave unpublished work.

If source/sink is unavailable or an operation times out, restore service and let
the same identity replay after the source lease expires. A sink commit whose
response is lost may already be durable; matching replay compares without updating.
A failed source acknowledgement has the same replay requirement. Do not manually
mark intent published, shorten leases or reset generations as ordinary recovery.

Identity, byte-limit, corrupt-data, unsupported-version or immutable-content
conflicts stop the runner for intervention. Check the configured pair, approved
format/limit and protected source/sink records. Never overwrite a conflicting
accepted record or reset receipts by guessing. Restore/fork/source-ID reuse can
make previously exported IDs refer to different content. Applications must
coordinate source and sink restore, logical identity and reconciliation before
resuming; the example neither retargets nor repairs conflicting history. It
provides at-least-once export, not exactly-once external execution.

## Repeatable functional validation

```sh
python3 scripts/check-audit-reporting.py
python3 scripts/check-audit-reporting.py --docker
cargo nextest run -p wdrr-scheduler-runtime --test audit_reporting_postgres \
  --run-ignored only --test-threads 4
```

The Python Docker workflow needs local Docker and Unix signals. It creates two
uniquely named PostgreSQL 17 containers with loopback ephemeral ports, invokes the
actual commands, checks repeated setup/binding, step/continuous delivery, SIGTERM,
immutable conflict refusal and sanitized output, then removes only its containers.
Its values are finite fixture budgets, not performance acceptance. It ignores
ambient WDRR configuration and does not use application databases.

Five Rust fixtures use real source/reporting stores, including actual pre-upgrade
history, bounded-backfill progress surviving a failed sink response, no source
locks during sink calls, duplicate tuple preservation, least-privilege roles,
failed ack, timeout/shutdown/task abort after acceptance and conflict refusal.
Post-commit response loss is modeled by a wrapper returning Unavailable after a
real sink commit; this is not a wire-partition or physical failover drill. Tests
use Docker unless separate disposable `WDRR_TEST_DATABASE_URL` and
`WDRR_TEST_REPORTING_DATABASE_URL` are supplied. The role fixture additionally
requires CREATEROLE. Do not point both URLs at the same database.

The [nextest configuration](../../.config/nextest.toml) reserves two slots for
each dual-store fixture, following nextest's
[heavy-test configuration](https://www.nexte.st/docs/configuration/threads-required/).
With four test slots, at most two such fixtures run concurrently. Cargo test lacks
this weighting; use `--test-threads=2` for this binary. Deployment authorization,
restore rehearsals and user-deferred load/storage/lag validation remain open
application gates under [0094](../../docs/0094-main-implementation-before-load-validation.md).
