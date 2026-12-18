# Durable app installation and runtime admission

`AppManager` binds the compiled `Apps` catalogue to the shared `Database`.
`initialize()` explicitly creates only framework metadata. `install(path, policy)`
applies immutable reviewed SQL assets and enables a successfully checked app.
`uninstall(path)` removes enablement while retaining tables, data, release metadata
and every migration fingerprint. Boot never creates metadata or applies migrations.

```rust
let manager = AppManager::new(database.clone(), catalogue);
manager.initialize().await?; // explicit offline infrastructure setup
manager.install("crm", MigrationPolicy::default()).await?;
let runtime = manager.start_runtime().await?;
let operation = runtime.enter()?;
// Perform an HTTP action, command, worker job or scheduler tick.
drop(operation);
runtime.close().await?;
manager.uninstall("crm").await?; // retained data; no down migration
```

Installation requires installed parents/required API generations and refuses an
upgrade that would break retained installed dependants. Uninstall refuses installed
children and required dependants, even if their code was omitted from the current
binary. The stored dependencies are authoritative for that check. Missing enabled
code, incompatible release or dependency metadata, migration fingerprint drift,
pending migrations and missing declared model tables or columns all prevent
runtime boot. A reviewed expansion can preserve admission for earlier binaries.
The model check verifies required tables and columns. Installation histories are
keyed by exact canonical owner.

## Package a feature app

Set `[package.metadata.db3]` with `app = true` in the feature's `Cargo.toml`.
Ship `db3.feature.json` at its root with a top-level app ID.

```json
{ "id": "note_labels", "name": "Note Labels", "version": "1.0.0", "apiVersion": 1 }
```

Export `pub fn definition() -> Result<AppDefinition, E>` with a displayable
error. `db3-apps` reads Cargo's locked graph and includes direct normal
dependencies with the marker, using each resolved crate alias. It checks for
duplicate app IDs during generation. The generated `packaged_apps()` checks
each linked definition's ID, version and API generation. Use its result in the
same catalogue for maintenance, web and worker entry points.
[Cargo metadata](https://doc.rust-lang.org/cargo/commands/cargo-metadata.html) ·
[Notes installation guide](../../../../../docs/EDITION.md#install-a-packaged-feature-app)

### Ship browser assets

Include prebuilt browser files in the crate. Add a `client` object to
`db3.feature.json` alongside the package identity.

```json
{
	"id": "note_labels",
	"name": "Note Labels",
	"version": "1.0.0",
	"apiVersion": 1,
	"client": {
		"entry": "dist/labels.mjs",
		"styles": ["dist/labels.css"],
		"files": ["dist/chunks/labels.mjs"],
		"navigation": [{ "id": "labels", "label": "Labels", "path": "" }]
	}
}
```

Use package-relative import and CSS resource URLs. Export a default mount
function that accepts `(container, { path, signal, refreshNavigation })`.
Return a cleanup callback for listeners or subscriptions. The generator
reads these assets from Cargo's resolved crate and links them into the app
definition through `AppDefinition::with_browser_client`.

Use `runtime.active_apps().browser_clients()` to mount manifests and exact
asset routes for globally admitted features. Use `scoped_browser_clients(root)`
for scoped candidates. Authorize the viewer's scope and check effective plugin
activation before returning a scoped manifest or serving any of its files.
[Notes browser example](../../../../../docs/EDITION.md#open-a-packaged-feature-in-the-browser)

## Contribute viewer navigation

Use `AppManifest::navigation` for declared menu links and
`AppDefinition::navigation` for links or badges computed from app-owned data.
A provider receives the authenticated actor, optional `PluginScope` and the
runtime's database through `NavigationContext`. Return
`NavigationDecision::Show` to replace its links, `Declared` to use them or
`Hidden` to omit the app. Use `runtime.navigation(actor_id)` for global
contributions and `plugins.navigation(actor_id, scope)` after the host
authorizes the chosen scope.
[Shared viewer navigation](../../../../../contracts/README.md#show-app-navigation-for-the-current-viewer)

## Offline maintenance and multiple processes

The database-scoped advisory maintenance lock serializes setup, installation,
uninstall and runtime admission. A process briefly acquires it to register a
`RuntimeSession`, then releases it. Several web/worker/scheduler processes and
machines may run concurrently. Job I/O does not hold the maintenance lock.
Concurrent runtime startup and clean shutdown wait asynchronously for this short
mutex for up to five database seconds. Schema/installation mutations fail fast
on contention. A long maintenance operation can still exceed that bounded wait
and return an explicit busy error.

Each session owns one dedicated MySQL connection and one named process lock. Its
operations use the existing shared bounded database pool; no connection is kept
per asynchronous handler. `RuntimeSession::enter()` returns a cheap in-flight
permit. `close()` rejects new admissions, drains existing permits and cleans up
app resources before removing the marker and connection. Stop and drain worker and
scheduler loops before closing their session. Parent HTTP/CLI adapters must keep
permits through completion, including synchronous callback setup.

Offline maintenance checks every durable runtime marker, including disconnected
or uncertain sessions. Dropping a session without close retains its marker.
After independently stopping and inspecting affected processes, an operator can call
`recover_runtime(id, RecoveryConfirmation::AllProcessesStopped)`. Recovery also
checks that the old process lock is no longer held; it refuses a live session.
A lost database connection is not proof that a process can no longer perform
external work, hence the explicit stop assertion.

Queue and scheduler schema setup use the same internal maintenance gate, so
metadata creation cannot race live registered runtimes. Offline installation
keeps pending work whose exact job name and payload version are still declared.
During install or uninstall, unstarted delayed deliveries of retired jobs are
removed with their scheduler receipts in the transaction that commits the app
state. A refused change retains the original receipts. Other work with an
incompatible job contract must drain first. An incomplete scheduler dispatch
must be reconciled before changing the app. Use registered runtime sessions
for all producers so the maintenance lock can enforce quiescence.

Safety metadata is queried directly. Only MariaDB's missing-table error (1146)
permits bootstrap without a service table; denied access, broken views and other
database errors refuse maintenance. Permission-filtered information-schema
listings are not used to decide whether runtime or pending-work checks exist.

## Run app lifecycle hooks

Use `AppLifecycle::after_install` for retry-safe setup after migration and model
checks. Use `before_uninstall` to refuse withdrawal after the framework checks
outstanding work. Both hooks receive the SQLx connection inside the existing
transaction. Hook writes, scheduled retirement and the new app state commit
together. A failed install hook leaves the applied migrations available for a
retry. A new release with an install hook uses offline installation.

Use `AppLifecycle::start` for resources acquired after all app definitions have
passed admission. Start runs in dependency order. Register each resource with
`startup.defer` as soon as it is acquired. Cleanup runs in reverse order after
work drains, including when a later hook fails. A failed cleanup retains the
marker and a later `close` retries unresolved callbacks. When a caller cancels
startup, the runtime attempts bounded cleanup under the same maintenance guard.
[Shared lifecycle contract](../../../../../contracts/README.md#run-app-lifecycle-hooks)

## Inspect the app catalogue

Use `AppManager::describe` for compiled and retained descriptions and
`AppManager::describe_running` with the host's admitted runtime for readiness.
The projection uses declared models, actions, jobs and schedules. Explicit
installation captures its public metadata alongside the release version.
Earlier receipts can still be inspected through the same API. Use
`ManagedHost::manage_description` to read the replacement under the same
transition. [Shared catalogue contract](../../../../../contracts/README.md#inspect-the-app-catalogue)

## Manage a feature app online

Bind `ManagedHost<T>` to a `ManagedGeneration<T>` and the startup function for
its replacements. Each generation contains the manager, admitted runtime and
service. Authorize the operator before calling `manage(AppAction, id)`. Place
the control handler outside ordinary app admission. An ordinary call takes a
lease with `acquire()` and retains it through its schema-dependent work.

Use the generation's `quiesce` callback to stop long-lived work, then `dispose`
to release host resources after maintenance. Callbacks should allow retry.
The host requires the current process to be the only registered runtime and
refuses staged expansions before draining. A database lock fences expansion
during the handoff. The host uses the existing maintenance actions and restores
services from durable state. An admitted action continues within its configured
budget if the requesting client disconnects. Use `resume()` to recover an
interrupted generation transition without repeating the mutation.

[Shared management contract](../../../../../contracts/README.md#manage-a-feature-app-online)

## Expand a schema before replacing the runtime

Mark a reviewed change that preserves the preceding release's reads and writes
with `Migration::expand(id, up, down)`. The first release needs an explicit
`install` with a compatibility-aware manager to record its baseline. Compile
the next release and run `manager.expand("crm").await?` or `apps:expand crm`
while the first release serves traffic. Use `start_runtime()` for both releases.

Expansion checks the applied migration ledger, dependency and API declarations,
running processes' job and schedule declarations, and outstanding job payload
versions. A successful expansion preserves the prior releases' exact migration
prefixes so a verified older binary can restart on the expanded database.
The same command can admit a code-only release after it verifies the existing
schema and work declarations. It advances the recorded release without DDL.
Runtime admission still checks its required tables and columns. Review the SQL
for compatibility with existing clients. Run incompatible work or schema changes
through offline `install` after draining the affected processes.

The ledger keeps the enabled release as it stages a target. If an expansion
fails after starting DDL, the old running process continues serving and the
catalogue reports `expandingTo`. Fresh processes wait for a verified release.
Only the target's immutable declarations can finish the expansion. Inspect and
complete the intended SQL, then acknowledge the precise migration checksum with
`apps:repair APP MIGRATION_ID CHECKSUM --applied`. Run `apps:expand APP` from
the same build to finish. Offline installation starts a new compatibility history.

## Retire storage across releases

Generate the compatibility expansion with `SchemaPlan::retire`. Commit its
asset with the logical snapshot that omits the retired objects. The SQL keeps
the old storage and relaxes required columns when the new writer needs to
omit them. Once this version is installed, drain processes that still use
the old storage. Use `SchemaPlan::drop_retired` with the matching committed
migration set to prepare cleanup. The installer checks the retirement IDs
before running cleanup on an existing database. A fresh install can apply
the complete history.
[Shared retirement contract](../../../../../contracts/README.md#retire-storage-across-releases)

## Partial SQL failure and repair

Before offline schema work, installation state becomes `failed`. Each migration records
`pending` before executing its SQL, then `applied` only after success. A SQL error
records `failed` when the connection still works; cancellation or lost connections
leave `pending`. Both states refuse automatic replay. MariaDB DDL is not assumed
to roll back. Multi-statement assets may partially succeed and require inspection.

Assets are trusted author-reviewed UTF-8 SQL. The existing `MigrationSafety` label
and explicit `MigrationPolicy` grants are preserved. This executor does not parse
SQL, prove author risk classification, enforce table ownership inside arbitrary
statements, or sandbox trusted feature code. App declaration ownership and actual
migration SQL review remain separate responsibilities.

After inspecting and completing the intended database changes, the explicit
`repair_migration(path, id, expected_checksum, MigrationRepair::AppliedAfterInspection)`
operation can confirm completion. It requires the exact stored/source checksum and
an uncertain row. It updates the ledger only. Follow it with `install` for
offline work or `expand` for the staged release to verify the history and shape.

## Reverse an authored app migration

`rollback(path, policy)` executes the latest immutable authored down asset
using the exact installed release and complete history. Stop and drain the
runtimes and remove dependent registrations. Use explicit destructive approval
through `MigrationPolicy::allow_destructive` or `apps:rollback APP --allow-contract`.
Uninstall preserves data and migration history.

The manager commits the failed app state and the `reverting` ledger row together
before DDL. It records `rolled_back` after success and retains the fingerprint.
A SQL error can leave `rollback_failed`. Inspect the schema before recording a
resolution using `repair_rollback` or the CLI's `apps:repair APP MIGRATION_ID
CHECKSUM --rolled-back` or `--restored`. A compatible `install` revalidates the
history and model shape before the app becomes available.
[Shared authored reversal](../../../../../contracts/README.md#reverse-an-authored-app-migration)

Online single-process administration, coordinated fleet draining and general
queue retention remain open.

## Activate a workspace feature

Set `AppManifest::plugin` to `PluginSpec { scope, default_on }`. Include the
plugin's named scope capture in each action pattern, such as
`ActionDefinition::at("/organizations/:organization/memo")`. Mount packaged
actions through `RuntimeSession::mount_routes_with_plugins`, passing the host's
request authorization and `PluginOptions`. Custom routes can use
`Plugins::allows` after checking the viewer's scope access.

Use `PluginOptions::parent` to resolve enclosing scopes. `list` reports scoped
availability and `set_active` switches a plugin at its own scope. Supply an
authenticated actor who may change that workspace. Effective state checks the
app's runtime admission and all required scopes. A globally withdrawn app can
keep its saved workspace decisions for a later install.

App preflight and change effects use the pending SQLx transaction. Concurrent
switches serialize across processes. Repeating the committed state skips
callbacks. A rejection rolls back the switch and related data writes.
[Shared scoped activation](../../../../../contracts/README.md#activate-a-workspace-feature)

## Verification

`apps/installation/tests/` owns the `app_installation`, `app_hooks`, `app_plugins` and `app_rollback`
integration targets using disposable MariaDB schemas. Tests
exercise data-preserving reinstall, dependency/child safety, simultaneous runtime
sessions, draining and interrupted close, stale-session recovery, partial and
cancelled DDL, immutable boot checks, independent maintenance-lock contention,
compatible binary restart through expansion, and refusal of pending incompatible
work. Database targets report a fixture error when test configuration is missing.

Canonical keys retain case-sensitive ASCII binary storage. Textual SQL projections
cast those known text fields to UTF-8 for SQLx; this changes decoding metadata,
not the stored identity or indexed comparison semantics.
