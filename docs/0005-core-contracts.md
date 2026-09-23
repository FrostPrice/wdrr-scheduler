# 0005 — Initial core contract choices

Status: Accepted for the first Milestone 1 implementation slice. Superseded by: none.

## Context

The Rust repository had a placeholder function but no scheduler types. The
initial implementation needs stable, application-neutral values before
database tables or workers are introduced. Milestone 0 still owns deployment
limits, deadlines, detailed WDRR eligibility, and service levels.

## Decision

- Partition, user, job, worker, lease token, application reference, and payload
  reference identifiers are separate Rust types. They contain opaque UTF-8
  text, must be nonempty, cannot contain NUL, and are bounded to 255 bytes.
  Applications may convert their own UUIDs or other IDs at the boundary.
- `Weight` and `JobCost` are positive `u32` values. A validated `WdrConfig`
  computes `quantum = base_quantum × weight`. Its maximum deficit must cover
  the maximum permitted quantum and job cost and must fit a PostgreSQL
  `BIGINT`. The configuration chooses no deployment defaults.
- User rate scope is explicit: provider, tenant, or namespace. It constructs a
  typed key that contains only the dimensions belonging to that scope.
- Jobs carry a stable ID, partition, effective user, optional original user,
  application reference, positive cost, business deadline, and versioned
  inline bytes or an opaque payload reference. A configuration check validates
  cost and inline byte length before admission. Deadline and policy checks
  that need server time or durable state remain for the PostgreSQL repository.
- The public job and outcome types are transport-neutral. Outcome error codes
  use a bounded identifier. These types do not execute work or imply that a
  database schema, worker, or API already exists.

## Consequences

The public types can be used by future adapters without borrowing one
application's domain model. The 255-byte identifier boundary and linear
quantum rule are now explicit contract choices; changing them later requires
a compatibility review. When a schema is added, its constraints and indexes
must agree with these bounds. No weight or rate default is inferred for a
tenant or provider by this slice.

See the [active design](0002-wdrr-scheduler-design.md) and
[milestone plan](0003-implementation-plan.md).
