# Local WDRR operator console

A React console for operating a scheduler through the consuming application's
management API. Build and launch it with Node.js 20.19+ in the 20.x line,
22.13+ in the 22.x line, or Node.js 24 or later. The launcher uses Node.js
built-ins to serve the bundle and proxy the management API.

```sh
cd examples/operator-console
npm ci
npm run build
npm start
```

The launcher prints a loopback URL and opens it in your browser. Enter the
management API URL and bearer token on the connection screen. Select
**Read-only session** to disable management commands. The form validates the
connection details, and each console view reports any upstream connection or
permission errors when it loads.

To configure the connection in the terminal, run
`npm start -- --url https://scheduler.example.com`. Enter the token at the
hidden prompt or supply `WDRR_MANAGEMENT_TOKEN` for scripted terminal launches.
With either launch path, use `--no-browser` to open the printed URL manually
or `--read-only` to enforce read-only mode. The launcher keeps the configured
token in process memory and sends it to the management API over HTTPS or to an
explicit loopback HTTP URL. Restart the launcher to change hosts or credentials.

Choose **Language** and **Theme** in the sidebar. These controls stay in view as you scroll. The interface supports
English and Brazilian Portuguese and follows the browser language by default.
Use **System** to follow the operating system's appearance or choose **Light**
or **Dark**. Preferences survive page reloads at the current launcher URL.

## Frontend development

From this directory, run `npm run typecheck`, `npm run lint`, `npm test`,
and `npm run build`. Type checking generates the client types from the
committed management OpenAPI snapshot. Run `npm run generate:types` to
refresh them in an editor after a contract change.

The live browser suite requires Rust, Docker, and Chromium. With
Docker running, execute these commands from this directory after `npm ci`.

```sh
npm run build
npx --no-install playwright install --with-deps chromium
npm run test:e2e
```

To use an installed Chromium, set `WDRR_CONSOLE_CHROMIUM_PATH` to its executable.
The suite starts the disposable smoke server and launches both writable and
read-only consoles on ephemeral loopback ports. It checks exact alias filtering,
scoped pagination, stale observations, audited controls and readback, and the
simulator and preferences.
It also checks browser and terminal setup, one-time configuration, mount paths,
upstream redirects and oversized responses, and local session and origin checks.

## Operator workflows

| View               | Operations                                                                                                                                                                                     |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dashboard          | See current partition capacity, bounded dispatch eligibility and outbox health, global capacity reconciliation, and the latest command. Open the detailed views from each panel.               |
| Partition overview | Watch coordinator status, capacity, bounded dispatch eligibility, and paged active queues. Pause, resume, drain, stop drain, or set provider limits and start spacing.                         |
| Queues & jobs      | Inspect dispatch blockers, look up any queue or scoped job by exact ID, and page job deliveries. Hold or release a queue, set weight, cancel or expire a job, or wake an inspected retry head. |
| User rates         | Inspect and set the existing start interval for an exact provider, tenant, or namespace user key.                                                                                              |
| Rate calculator    | Convert a request target to a start interval and estimate throughput using concurrency and average time in flight.                                                                            |
| Reconciliation     | Run bounded global, partition, and queue checks. Request a repair after a complete scan detects drift.                                                                                         |
| Outbox and metrics | Inspect bounded outbox health and unpublished deliveries, and filter the Prometheus response.                                                                                                  |
| Documentation      | Learn how WDRR schedules work, try synthetic configuration examples, follow underlined terms to their glossary definitions, and troubleshoot missing routes or targets.                        |
| Session activity   | Review the latest 100 command attempts and receipts from this tab.                                                                                                                             |

Enter the namespace, tenant, and provider and select **Watch partition**. The
outbox, metrics, and global capacity check are available before choosing a
partition. The visible view refreshes every 15 seconds when auto-refresh is
enabled. A failed refresh retains the last result and marks it stale.
Eligibility and outbox figures describe bounded samples. The active queue list
uses live cursor pages. Inspecting a queue in **Queues & jobs** keeps the current
page and highlights the selected row. **First page** starts a fresh pass when
queue membership changes. The hold badge reports the manual hold state, and the
queue inspector shows observed dispatch blockers, provider and user start slots,
and the first job's readiness and deadline. On wide screens the inspector sits
beside the list. Closing it returns focus to the selected queue.

### Throughput estimates and rate calculator

**Partition health** shows the provider partition's shared ceiling in attempt
starts per second, minute, and hour. **User rates** shows the same estimate for
the selected user rate key. Tenant and namespace user limits are shared across
the providers in their scope. The queue inspector uses the stricter of the
observed provider and user start intervals. These ceilings assume eligible work
and available capacity. Actual start and completion throughput depend on queue
contention, readiness, concurrency, and job duration.

Open **Rate calculator** in the sidebar, with or without a watched partition.
For 120 requests per minute, enter **Requests** `120`, **Window length** `1`,
and **Time unit** **Minutes**.
The calculator supports milliseconds through weeks and rounds the interval up
to a whole microsecond when needed to stay within the requested rate.
Each input has a description beside it. **How the calculator works** shows
the formulas, a worked example you can load into the form, and a comparison of
common request targets and slot limits.

Enter the average time from claiming a job to freeing its in-flight slot.
The scheduler frees the slot when it commits the outcome, schedules a retry,
or releases the claim. The calculator shows how many concurrent slots the
calculated rate requires and estimates sustainable starts using the lower of
that rate and the slot limit divided by the average time in flight. A watched
partition supplies the initial slot limit and makes its current throughput
estimate available. You can override the
slot limit for planning or select **Plan for one user queue** to use one slot
within a provider partition. For example, 120 requests per minute with an
average of two seconds in flight requires four slots. Two slots would sustain
about 60 starts per minute under those assumptions.

In **Set provider rate** or **Set user rate**, select **Use calculated interval**
to fill the interval field and preview the proposed rate. Enter an audit reason
and select **Confirm** to save that interval. Use **Set concurrency** to change
the provider's configured in-flight limit.

### Audited commands

Review the exact target and enter an audit reason before confirming a command.
The management API authorizes each operation and supplies the audit actor.
Routes and permissions depend on the application's management profile, so each
panel reports its own errors. After a command attempt the console reads the
exact target and shows that observation separately from the command outcome.
If the response was lost or the read failed, use **Check target again** to
repeat the read without resending the command. Use [the operator runbooks](../../docs/operations/README.md)
for diagnosis and recovery.

## Display aliases

The console displays scheduler-configured aliases alongside provider and user
IDs when available. Enter the provider ID when selecting a partition. Use
**Filter active queues** to find queues by an exact effective-user ID or alias.
If several queues share an alias, each result shows its own ID. **Queue lookup**
still opens an exact ID, including an inactive queue.

To edit an alias, select **Edit provider alias** under **Partition controls**
or **Edit user alias** in the queue inspector. Leave the alias field empty
to clear it. Enter an audit reason and confirm. The command receipt shows a
readback of the exact target.

The disposable fixture enables both routes through its partition management
router. Consuming applications supply `ManagementControls::display_alias`
and grant `SetProviderDisplayAlias` and `SetUserDisplayAlias` for the relevant
targets. See [decision 0113](../../docs/decisions/management.md#decision-0113).

## Troubleshooting HTTP 404

Use the request displayed beneath the error to identify the route and its exact
target. A basic management router exposes partition health, active queues, and
queue dispatch. Other operations depend on the consuming application's mounted
routers. The console knows the full contract even when the application uses only
a subset. If the route is mounted, verify the partition, user, job, or exact
user-rate key in that request. The management API uses the same `not_found`
response for missing routes and missing targets. The local launcher's own route
mismatch is reported as `unsupported_console_route`.

Pass the management mount point to `--url`. For example, pass
`https://scheduler.example.com/management` if the health endpoint starts with
`/management/v1/partitions/`. The console appends `/v1/...` or `/metrics`.

The in-console **Documentation** view includes interactive diagrams of job delivery, queue visits, and command readback. Select a stage or use **Previous** and **Next** to step through each flow. The credit example lets you change quantum, weight, and cost. It walks
through a mixed-cost example and shows which settings belong in the consuming Rust application and which can be
changed through the console. See the [active scheduler design](../../docs/0002-wdrr-scheduler-design.md)
for the full policy.

## Animated scheduler simulator

Open **Documentation → Simulator**. Change the base quantum, deficit cap,
queue weights, FIFO job costs, and holds, then select **Apply scenario**. Play or
step through cursor movement, credit, and claims. The simulator assumes each
claim completes immediately and uses manual holds as its eligibility gate.
It runs entirely in the browser.

## Disposable scheduler fixture

In a separate terminal at the repository root, run:

```sh
cargo run -p wdrr-scheduler-management --example smoke_server
```

Use the printed URL, the fixture's `synthetic-console-operator` credential, and
partition `sample / tenant / provider`. Queue `user` has the retrying head
`sample-job` and an overdue `due-job`. Use `repair-user` to inspect queue drift.

The console operator can inspect and repair global capacity and inspect and
set user rates in this disposable fixture. The fixture also includes separate
credentials for global outbox (`synthetic-global-reader`), metrics
(`synthetic-metrics`), global capacity inspection (`synthetic-capacity-reader`),
and user-rate inspection (`synthetic-user-rate-reader`).

Press Enter in the fixture terminal to stop it. See the
[fixture documentation](../../crates/wdrr-scheduler-management/README.md)
for PostgreSQL requirements.
