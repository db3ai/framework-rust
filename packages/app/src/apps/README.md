# Recursive apps

`AppDefinition` describes one reusable feature. Its children use exactly the same
definition shape. `Apps::new` validates the complete compiled catalogue before
any handler runs; `activate` selects an immutable contribution snapshot. Every
action and command receives the existing host `App`, which owns shared services.

```rust
use db3_app::apps::{ActionDefinition, AppDefinition, AppManifest, Apps};
use db3_app::http::{Method, Response, Router};

let mut reports = AppDefinition::new(AppManifest::new("reports", "Reports", "1.0.0")?);
reports.actions.push(ActionDefinition::new(
	Method::Get,
	"report",
	"list",
	|_request, host| async move {
		Ok(Response::text(200, host.config().get("APP_NAME").unwrap_or("Reports")))
	},
)?);
let mut crm = AppDefinition::new(AppManifest::new("crm", "CRM", "1.0.0")?);
crm.children.push(reports);
let apps = Apps::new(vec![crm])?;
let active = apps.activate(&["crm", "crm/reports"])?;
let mut router = Router::new();

// This example deliberately declares its page public. A protected app supplies
// a guard that authenticates the request and authorizes its owner/action.
active.mount_routes(&mut router, |_owner, request, _host| async { Ok(request) })?;
// GET /crm/reports/report/list is now a framework-owned route.
```

The same definition can come from a local workspace crate or a published Cargo
dependency. Adding/removing Rust code requires rebuilding and restarting the
host. Definitions do not create nested host runtimes or open separate databases.
Feature services can use existing host services and keep domain rules behind
their own public APIs.

`host.app_service(&owner, factory)` shares one custom service per app path and Rust
type. Parent and child apps can reuse a service type without sharing its product
state. Changing the selected snapshot does not evict these cached host-owned
services or close their resources; explicit lifecycle cleanup remains necessary.

| Contribution | Root app | Child app |
| --- | --- | --- |
| App path | `crm` | `crm/reports` |
| Controller action | `/crm/contact/list` | `/crm/reports/report/list` |
| Command | `crm:import` | `crm:reports:export` |
| Job/schedule | `crm.sync` | `crm.reports.refresh` |
| Model | `crm.Contact` | `crm.reports.Report` |
| SQL table prefix | `crm_` | `crm__reports_` |

App identifiers begin with a lowercase ASCII letter, contain lowercase letters,
digits or single underscores, and have at most 40 bytes. Consecutive/trailing
underscores and framework service names are reserved. Reserving `__` makes the
SQL mapping unambiguous: `crm_reports` and `crm/reports` cannot own the same prefix.
An owned table must fit MariaDB's 64-byte identifier limit and have a nonempty
local suffix beginning with a lowercase letter, using lowercase ASCII letters,
digits or underscores, and without `__`. Lowercase table names avoid ambiguous
aliases across MariaDB installations with different case policies. The catalogue also
rejects duplicate tables and model names before returning.

`manifest.requires` and `manifest.optional` use absolute app paths and exact
positive API generations. A nested app implicitly depends on its parent.
Required apps and parents must be explicitly selected for activation. Optional
apps may be absent or disabled; when their code is present its generation must
match. Enabled dependencies precede dependants in `ActiveApps::describe`.
Cycles are invalid, including a parent depending on its own child.

Contributions remain explicit:

- `actions` hold declared method/controller/action handlers. Mounting requires
  a host-supplied asynchronous guard. A rejected guard prevents handler execution.
  The router checks the entire mount batch before adding any route, including
  conflicts with host HTTP and WebSocket routes. No method is exposed by reflection.
- `commands` contain local `CommandDefinition` values. `active.commands()` creates
  a namespaced registry using the same command contract as other framework code.
  Discovery runs no handlers. Commands do not automatically become HTTP actions.
- `models` associate public names with existing `Arc<Model>` definitions. The
  active model list preserves each structured owner and original model identity.
- `migrations` optionally contain a `MigrationSet`. Its exact owner and release
  must match this definition. `active.migrations()` exposes assets for explicit
  planning; construction and activation never execute SQL.
- `jobs` declare stable names and positive payload versions. `JobDefinition::handle`
  attaches execution code owned by the same app crate. `active.job_handlers()`
  builds the worker registry; payloads only serialize the stable name/version.
  `schedules` declare positive intervals, local jobs and exact payload versions.
  `with_data` and `on_queue` supply the app's recurring payload and named queue;
  `active.schedule_bindings()` builds the scheduler bindings. The queue and
  scheduler services execute these contributions through an installed runtime.
- `client` declares a package-relative entry and app-relative navigation. Paths
  reject URL syntax, traversal, encoded separators and backslashes. Client entries
  are build metadata; no automatic Vue/Vite bundling or browser navigation runtime
  is provided yet. Render names and labels as text. Menu visibility grants no
  authorization for actions.

`Apps::describe` returns detached metadata for the entire catalogue.

Set `model_migrations` on a local definition to generate from its `models`
and an empty or previously authored baseline. Call `make_app_migration`
before constructing the host. `Apps::new` reads reviewed assets from
`db3/app-migrations/<app-id>` at the project root and binds them to the
feature's manifest version. For a packaged feature, set `ModelMigrations.assets`
to `(filename, include_bytes!(...))` pairs or provide a frozen `MigrationSet`.
[Feature migration contract](../../../../contracts/README.md#generate-a-feature-app-migration)
`ActiveApps::describe` returns selected metadata in dependency order. Neither
surface serializes handlers or connects services.

For database-backed hosts, use `AppManager::start_runtime()` after explicit
installation. It validates installed releases, migration checksums, dependencies
and model tables/columns before constructing its `ActiveApps` snapshot.
`runtime.mount_routes(...)` and `runtime.execute_command(...)` retain admission
permits through actual asynchronous completion, so `runtime.close()` can drain
them before schema maintenance. The direct `Apps::activate` API above remains a
low-level composition tool; it does not establish durable runtime admission.

### Describe routes and offer them to agents

Mount an `ActionDefinition::described` under `/api/apps`. Its `RouteContract`
supplies the actual method and path and carries the risk, success status and
input schemas. Generate the OpenAPI document with `route_open_api` and render
it with `route_reference_for_routes` to preserve declaration order.

Pair each part's JSON Schema with a parser using `RouteInput::with_params`,
`with_query` or `with_body`. Read HTTP input with `read_route_request`, then
use `RouteInput::parse` in the admitted action shared with tools. A parser
receives `Option<Value>`, can return a transformed value and uses
`RouteInputIssue` for its first public failure. Keep data authorization in
the action and preserve the verified caller.

Select allowed tools with `route_tools`. Supply bearer authorization to
`route_mcp` for external clients. In an agent, pass the selection to
`db3_app::ai::app_agent_tools` and resolve the verified caller from
`ToolContext`. Both invoke the existing app action with fixed scope
parameters and apply its current checks. Report public refusals as
`RouteFailure` so the model can read their text.

Set `RouteContract::upload` with `RouteUpload::new` and mount it with
`ActionDefinition::described_stream`. Call `receive_route_upload` with a
resolver that authorizes the actor's library. The returned item is available
after validation and publication. Enable the `image-processing` feature for
raster uploads.

Mount a file action with `ActionDefinition::described_stream` and supply
`send_route_file` the authorized caller and a library resolver. The runtime
retains its admission permit while the response stream is open. The adapter
resolves `:file` inside the library and serves its version history for `?about`.
[Scoped tool contract](../../../../contracts/README.md#give-an-agent-a-scoped-app-route)

Package presence, installed schema and runtime enablement remain distinct.
Native code inclusion still requires rebuilding. Maintenance currently requires
all registered processes to stop, with explicit recovery after an unclean exit.
Uninstall preserves data/history and never implies SQL rollback. See
[installation](installation/README.md) for preflight, partial-DDL recovery and
limits; per-app resource lifecycle hooks and online fleet switching remain work.

Behavior tests in `tests.rs` exercise the shared host, controller guard, namespace
derivation, parent/dependency selection, atomic mounting, metadata validation,
table ownership and migration owner/release matching without external providers.
