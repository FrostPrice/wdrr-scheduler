# WDRR Scheduler management adapter

This optional crate exposes the initial partition API in
[decision 0071](../../docs/0071-partition-management-http-api.md). It depends on
core ports and Axum/Serde. Production dependencies do not include PostgreSQL or
the worker runtime.

Applications implement `ManagementAuthorizer` to validate a Bearer credential,
grant the exact partition/user/operation, and return an authenticated `ActorId`.
The router requires this authorizer; read permissions do not imply write access.
Audit actors come from authorization. JSON bodies cannot override actor or scope.

Use `partition_inspection_router` with a `ManagementInspection` adapter for health,
bounded active queues, and queue dispatch snapshots. Use
`partition_management_router` with `ManagementControls` to also expose pause,
drain, queue hold/weight, provider spacing/concurrency, and unstarted capacity.
The existing PostgreSQL inspection adapter implements all three read ports;
control adapters are supplied separately. See the explicit composition in
[`tests/support/mod.rs`](tests/support/mod.rs).

Serve or merge the returned Axum `Router` in the application. Configure TLS,
request timeouts, connection/pool limits, and real authorization policy there.
`OPENAPI` exports the authoritative JSON contract for an application to serve
through its own documentation route. There is no bundled production listener or
credential implementation. Snapshot responses remain observations; they never
authorize provider execution or certify a completed drain.

The synthetic [`smoke_server`](examples/smoke_server.rs) example is a loopback-only
contract fixture backed by a disposable PostgreSQL database. It uses development
dependencies and test credentials. Run its local collection as described in the
[Postman checks](../../postman/README.md). It closes when stdin closes.

```sh
cargo nextest run -p wdrr-scheduler-management --all-targets
cargo nextest run -p wdrr-scheduler-management --test management_postgres --run-ignored only
```
