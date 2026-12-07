# Scheduler operations runbooks

These runbooks describe implemented interfaces and application-owned recovery.
They assume an authenticated management service hosted by the application and
PostgreSQL-backed scheduler runtimes. Applications decide credentials, exact
permissions, event encoding, shutdown wiring, and provider idempotency.

| Symptom or operation | Runbook |
| --- | --- |
| Accepted work is not progressing, saturation, provider outage | [Diagnose dispatch](diagnose-dispatch.md) |
| Coordinator loss, stuck leases, cancellation, shutdown, database restore, optional wake advice | [Recover workers and hosting](recover-workers.md) |
| Metrics, runtime histograms, exporter/dashboard reference and reproducible fault drills | [Metrics and recovery drills](metrics-and-drills.md) |
| Optional Redis/L1 loss, stale observations, expiry and bounded rebuild | [Recover cache projections](cache.md) |
| Payload windows, maintenance wiring, retained history and interruption | [Payload retention](retention.md) |
| Counter/head drift, bounded repair, outbox backlog | [Reconcile state and inspect delivery](reconcile-and-delivery.md) |
| Protected whole-source audit export, reporting sink replay/conflicts and restore | [Audit reporting reference and runbook](../../examples/audit-reporting/README.md) |

Use synthetic values in commands and supply credentials through the application.
For the curl examples, set `MANAGEMENT_URL` to the hosted base URL and
`MANAGEMENT_TOKEN` to an appropriately scoped credential. Examples use
`sample/tenant/provider`; substitute only authorized targets. A partition grant,
job grant, global outbox grant, and global capacity grant are independent.
All optional routes require their corresponding constructor to be installed.
Consult the service's selected OpenAPI profile rather than assuming every route
in the full generated contract is enabled.

A `401` asks for valid credentials; `403` means the exact operation/target is not
allowed. `404` can mean absent/wrong-scope state or a route that was not installed.
`400` indicates invalid bounded input; `409` is an explicit command refusal;
`503` indicates unavailable authorization or storage. Preserve sanitized failures
and record authenticated audit reasons, without logging tokens or payloads.

A diagnostic snapshot is an observation. It cannot authorize a claim, provider
call, publication, repair, or completed drain. Active jobs are removed from
scheduling only through supported lifecycle transitions; raw active-job deletion
and Redis-key edits are not recovery procedures.
