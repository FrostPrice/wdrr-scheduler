# Local WDRR operator console

Run the console with Python 3.9 or later. The launcher opens a loopback URL in
your browser and prints the same URL in the terminal. Pass `--no-browser` to
open it manually. The launcher uses only the Python standard library. It connects
to the consuming application's existing management API using a bearer token.
The API continues to authorize each operation and supplies the authenticated
audit actor.

```sh
python3 examples/operator-console/console.py --url https://scheduler.example.com
```

The launcher prompts for the token without echoing it. For scripted local
launches, supply `WDRR_MANAGEMENT_TOKEN` through your environment. The console
keeps it in process memory. It sends credentials over HTTPS or to an explicit
loopback HTTP address, such as a local fixture or a port forwarded through an
approved tunnel. Pass `--read-only` to disable queue changes for the session.
Restart the launcher to switch management hosts or credentials.

Enter the namespace, tenant, and provider, then select **Watch partition**.
Health, eligibility and the current active-queue page refresh every 15 seconds
while the tab is visible. Select a queue for dispatch blockers and its head job.
If your API profile exposes the hold setter and your credential has permission,
you can hold or release that queue after reviewing the target and entering an
audit reason code. A hold gates dispatch for that queue and preserves its
existing leases. The console reports the command outcome and refreshes the
observations.

Each panel reports its own read errors since application profiles and grants may
differ. A failed refresh leaves the previous observation visible and marks it
stale. Eligibility figures apply to the sampled queues and blocker counts can
overlap. See the [dispatch runbook](../../docs/operations/diagnose-dispatch.md).

## Prototype acceptance

- The launcher serves a local browser UI and uses the existing management API.
- The operator can watch health and eligibility, page active queues, and inspect
  a queue and its head job.
- Queue hold and release require an exact target and an audit reason, and the UI
  displays the API outcome and a refreshed queue observation.

For a disposable backend, run
`cargo run -p wdrr-scheduler-management --example smoke_server -- --interactive`
in a separate terminal. Use the printed URL, the fixture's
`synthetic-operator` credential, and partition `sample / tenant / provider`.
Select queue `user` for the hold/release workflow. Press Enter in the fixture
terminal to shut it down and clean up its resources.
The [fixture documentation](../../postman/README.md) describes its PostgreSQL
requirements and the existing management contract checks.
