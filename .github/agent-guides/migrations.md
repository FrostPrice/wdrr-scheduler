# PostgreSQL migration guide

Use this guide for schema changes anywhere in the repository. Store the SQL in
`crates/wdrr-scheduler-postgres/migrations/`; the PostgreSQL crate owns the
authoritative schema. Read the [implementation guide](implementation.md),
[active design](../../docs/0002-wdrr-scheduler-design.md), and relevant
decisions before editing tables that carry scheduler state.

## Naming and history

- Name each forward migration `<YYYYMMDDHHMMSS>_<action_and_subject>.sql`.
  Use a unique UTC timestamp and a concise lowercase snake_case description
  of the change, such as `20260925143000_add_job_retention_index.sql`.
  Describe the SQL's actual scope rather than its milestone. The corrected
  initial schema keeps its existing 12-digit version to identify the same
  baseline; use the 14-digit form for new migrations.
- Keep versions in increasing order. Do not reuse a version or change an
  applied migration's version, filename, or contents. SQLx records each
  version and checksum and validates applied migrations on later runs.
- Use a new forward migration for subsequent schema changes. Include data
  backfills and constraint changes explicitly, with an ordering that works
  for existing rows. Never edit `_sqlx_migrations` to bypass validation.
- The initial schema migration was corrected while this repository had no
  application users. The pre-release correction for decision 0115 also put
  `ring_turn_end` and its cursor constraint in the baseline and removed the
  separate column migration. The unreleased baseline also names the
  original payload and concurrency checks so migrations `20261201160000`
  and `20261112000200` can drop them directly even with
  `quote_all_identifiers=on`. These corrections assume a fresh database.
  A disposable database that applied its old contents
  must be recreated before using the corrected baseline. For a database
  whose data must be retained, stop and plan a reviewed transition from its
  recorded migration history; do not silently reset it.

## SQL rules

- Use `CREATE TABLE IF NOT EXISTS` and `CREATE INDEX IF NOT EXISTS` for
  creation statements that may be replayed. Prefer stable, explicit names
  for indexes and other separately managed objects. For conditional changes
  to existing tables, use the appropriate PostgreSQL existence guard only
  when skipping the operation preserves the intended schema.
- Idempotence means reapplying the SQL to the *same* schema and data does not
  fail or erase state. PostgreSQL's `IF NOT EXISTS` only checks a name; it
  does not check that an existing table or index has the desired definition.
  Review and test schema shape separately. Do not treat it as drift repair.
- Make destructive changes, renames, backfills, and new constraints explicit
  and review their effect on durable jobs, FIFO, rates, leases, and outbox
  state. Preserve the lock and transaction invariants in the active design.
  Do not provision operator policy values from a schema migration.
- Keep migrations compatible with SQLx's transactional PostgreSQL runner.
  If an operation cannot run in a transaction, document and test the chosen
  migration mechanism before adding it.

## Verification

1. Apply migrations to a fresh dedicated PostgreSQL database using the
   `schema_postgres` integration test. Run the wider PostgreSQL tests when
   affected queries or constraints change.
2. Reapply the changed DDL directly to that same schema and check that
   existing rows, constraints, and indexes remain valid. Run SQLx's migrator
   again to verify its normal repeat-run behavior.
3. Check the resulting catalog definitions, not just successful execution.
   A skipped `CREATE` can conceal a mismatched table or index.
4. Run the relevant Rust checks in the [verification guide](verification.md)
   and review the staged SQL and documentation together before committing.

The [migration directory](../../crates/wdrr-scheduler-postgres/migrations)
contains the ordered source files. SQLx embeds that directory relative to the
PostgreSQL crate's `Cargo.toml`.


## One lease per FIFO upgrade

When upgrading existing databases, keep new claims quiesced and use the
[leased FIFO preflight, bounded repair and fenced drain](../../docs/operations/recover-workers.md#duplicate-fifo-leases-before-upgrade).
Hold SQLx's advisory lock on one session from before the preflight through
the last migration. Release it on errors and discard the session on
cancellation. For direct SQL, exclude concurrent migrations and run the
same check explicitly. Require each table after its creating migration
succeeds and the jobs table after any successful SQLx history. Compare the schema of each visible scheduler table
and the SQLx ledger with `current_schema()` before trusting names resolved
by `search_path`. Require permanent tables. When adding a scheduler table,
include it and its creating version in that check. After the corresponding
migrations, require the reporting state singleton and enabled reporting
capture and terminal-time triggers on their intended tables.

For new timestamps decoded directly as Chrono values, bound the database
column to finite values before UTC year 262143. Include the column in the
table's timestamp check and exercise the boundaries in `schema_postgres`.
Keep preflight's expected timestamp expressions aligned with the DDL.
Dropping and recreating a checked column also requires restoring its check.

Before trusting the unique lease index, check its schema, table, validity,
uniqueness, key definitions and predicate. Refuse a missing index when
SQLx has recorded migration `20261216182700`. Check leased FIFOs on both
sides of that migration. A lease outside the first two active sequences
proves a minimum of three jobs even if the stored head is correct.

Verify the definition of any existing displacement column and validated
check constraint. Require both once SQLx records `20261216202653`. Before a
manual recovery or drain, run that file and `20261217130415` together in
one transaction. A matching constraint can predate the backfill.
`schema_postgres` exercises refusal, preservation of tokens, incomplete and
complete queue repair, recovery, SQLx replay and enforcement after upgrade.

## Audit reporting capture upgrade (0107)

Validate the enqueue column before allowing migration `20261216173000`
to reuse an existing definition and on subsequent migrations. It must be
a non-null, full-precision `timestamptz` with the built-in
`statement_timestamp()` default. Keep the preflight and forward validation
consistent. See the [repair guidance](../../crates/wdrr-scheduler-postgres/migrations/README.md#audit-delivery-eligibility).

The reporting migration takes a writer-conflicting lock on `scheduler_audit`, adds
its capture ledger and freezes the historical boundary without bulk backfill.
SQLx wraps it transactionally; direct SQL replay must use an explicit transaction.
Replay must not reset the frozen boundary, checkpoint, identity binding or receipt
state. The new audit configuration constraint is intentionally NOT VALID for old
rows with newly NULL fields; PostgreSQL still checks every new insert/update.
Do not replace it with an unbounded validation scan as a routine cleanup.

Capture is AFTER INSERT, SECURITY INVOKER, and resolves its companion table through
the audit table's schema rather than a caller-controlled search_path. Coordinate
quiescence, lock/statement budgets and grants before upgraded writers resume.
Existing audit-writing roles need INSERT and SELECT(audit_id) on the delivery
ledger; no receipt UPDATE privilege is implied. Missing grants fail the complete
audit/transition transaction rather than silently losing reporting intent. Audit
capture adds retained metadata even when a reporter is not running. It grants no
job authority, source erasure or zero-overhead/zero-pause upgrade promise.
