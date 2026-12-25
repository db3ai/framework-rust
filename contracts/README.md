# Framework edition contracts

## Background jobs

### Generate a background job

Run `queue:make-job ReviewSavedNoteJob` with the edition's CLI. Use a PascalCase
name ending in `Job`. The command can run without application configuration.
It writes a new file and refuses a duplicate, including a competing create.
The generated decoder requires a non-blank string `message`. The unfinished
handler fails explicitly. Implement the work and register the job before dispatch.

| Edition | Application source |
| --- | --- |
| TypeScript | `server/jobs/ReviewSavedNoteJob.ts` |
| Go | `jobs/review_saved_note_job.go` |
| Rust | `src/jobs/review_saved_note_job.rs` |

The Rust app prefix comes from its job catalogue. Editors can call the job
template operation to preview the same source. The durable fixture installs
`review_labels.review_saved_note_job`, records its unfinished failure and
runs the authored handler in a separate worker. Uninstalling the feature
withdraws job admission and retains the failed delivery.
[Shared cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/queue-job-generation-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-queue-job-generation.mjs)

### Dispatch a job from the console

Use `queue:dispatch JOB [JSON_OBJECT]` to submit a delivery through the running
edition's durable queue. The command resolves the job before it enqueues.
With an installed Notes summary, dispatch
`demo.refresh-workspace-summary` to `notes-scheduled` and consume it in a
separate worker configured for that queue. If omitted, the payload is `{}`.
Use `--queue`, `--delay` in seconds and `--tries` to choose the destination,
earliest claim time and attempt budget.

The acknowledgement contains the new delivery ID. Only the worker runs the
handler. The Notes test checks that a malformed payload is refused and that
the summary worker processes an ordinary dispatch alongside scheduled runs.

[Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#dispatch-a-job-from-the-console) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#dispatch-a-job-from-the-console) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#dispatch-a-job-from-the-console)

### Declare jobs in a feature app

Give a declared job a stable identity and bind its executable handler in the
feature package. The worker resolves the handler from its installed release.
Keep the payload contract compatible while previous workers serve. Choose an
active queue when dispatching. Disabled or removed packages leave earlier
receipts available and their jobs are withdrawn from new producer admission.

The Notes package case sends a Note Labels job from the new build after an
additive expansion. In Go and Rust the previous worker executes the package's
callback after both direct dispatch and a manual scheduler run. The console
finds the completed run by delivery ID, including after package removal.
The Go retained-run test checks saved progress, recurrence and retirement.
TypeScript's Social lifecycle case verifies restoration on a fresh worker.
[Notes package test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-feature-packages.mjs) · [TypeScript lifecycle test](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/apps/tests/Apps.test.ts) · [Go app reference](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/apps/README.md#declare-jobs-and-schedules) · [Rust app reference](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/packages/app/src/apps/README.md)

### Configure job retries

Persist the backoff and retry window when accepting a job. Linear backoff
multiplies the base delay by the consumed attempt count. Exponential backoff
doubles the delay after each failed attempt. Apply the cap first, sample the
upper half of the capped delay when jitter is enabled, and round up to a whole
second. An explicit zero delay makes an ordinary retry available immediately.

The window starts at acceptance and becomes an absolute deadline. An ordinary
failure ends the job when the next retry would fall after that deadline or the
worker has used the attempt budget. A permanent error also ends the job.
An explicit deferral returns the job to the queue without spending an attempt
and keeps its original retry deadline. The deadline governs ordinary retries
after failures. A first delivery can still start after the deadline.

Use `QUEUE_RETRY_BACKOFF`, `QUEUE_RETRY_DELAY_SECONDS`,
`QUEUE_RETRY_MAX_DELAY_SECONDS` and `QUEUE_RETRY_JITTER` for process defaults,
or pass a policy with the individual dispatch. The native MariaDB adapters
continue to use their fixed retry delay for deliveries without an accepted
backoff. Apply the additive queue migration to read or write the native policy.

The shared tests check the persisted delay and attempt state in MariaDB. Notes
then runs a provider refusal, a deadline that prevents another retry and a
successful replay using the ordinary worker and console commands.
[Shared timing cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/queue-retry-policy-v1.json) · [Notes provider test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs)

### Inspect failed deliveries

`queue:failed --limit=25` returns an array of terminal deliveries from the
configured MariaDB or Redis transport, newest first. The default is 100 and
the limit accepts integers from 1 through 500. Each entry has `id`,
`connection`, `queue`, `job`, `maxTries`, `exception` and `failedAt`.
IDs are opaque strings. The response omits payloads and limits diagnostics
to the first 300 characters of the first line. `failedAt` is UTC ISO 8601
with milliseconds. Older Go MariaDB failures without a stored time return
`null`. Use the listed ID for ordinary queue replay.

[MariaDB Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs) · [Redis Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs)

### Replay a failed queue job

An authorized operator can replay a retained MariaDB failure after repairing
the cause. A waiting, running or missing delivery cannot serve as the source.
Each replay keeps the handler, payload, queue, attempt limit and backoff by
default. It starts with a fresh ID and budget and keeps the original failure
and idempotency key. Operators can set a queue, delay, backoff and retry window.
Lineage holds the immediate failure ID and the TypeScript source UUID.
Native acceptance and lineage commit together.

The shared test inspects a delayed replacement and completes an immediate
one on its first attempt. Native cases reject the lineage write and check
rollback. After simulated Resend refuses an unread-notification delivery,
Notes lists the failure and replays its ID with the original provider key.
Native producers check the saved handler and version against the active catalogue.

[Notes provider replay test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs)
[Shared replay fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/queue-replay.json) · [TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#replay-a-failed-queue-job) · [Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#replay-a-failed-queue-job) · [Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#replay-a-failed-queue-job)

### Chain queue jobs

Only a successful step releases its successor, which inherits the queue,
attempt limit and backoff. Replay keeps the held tail, and app maintenance
checks pending steps. Native SQL commits completion and promotion together.
Redis commits parent completion, any retained result and successor admission
under the same lease. For recorded jobs, a replacement lease on the accepted
delivery can finish promotion after MariaDB commits the parent. A second
publication with a new delivery ID only acknowledges its own receipt.

Notes replays a failed count check after adding a note. On Redis it rotates
the producer, recovering parent worker and successor worker across the three
editions. The fixture also resumes a recorded chain after SQL completion.
[Notes chain test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs)

### Batch queue jobs

Each submission is accepted independently in input order. Acceptance stops
at the first error and the acknowledged receipts stay live. Go and Rust return
those receipts with the error. Execution order belongs to the worker. Notes
runs the summary even when its peer count check fails, and MariaDB cases
reject the second submission to verify the first remains queued.
Use `--composed` or `--composed-redis` to run the batch and chain cases together.
[Notes queue composition test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs)

### Record a job run

MariaDB retains the authorized tenant, input, checkpoints and attempts.
Deliveries carry only `runId` and `deliveryKey`. The shared cases cover
completion, failure, blocking, cancellation, retry and deferral. A new lease
marks the prior attempt interrupted and fences its writes. Children check
ancestor cancellation. The delivery and run recover together after an
interrupted SQL settlement.

Notes stores the count, attempt and events whether submitted through
`queue:record-summary` or `queue:dispatch demo.record-workspace-summary`.
Named dispatch prepares the run before acceptance and returns the delivery
ID. Use `{"tenantId":"notes-workspace"}` and target `notes-scheduled`.

A schedule can target the same retained job. The shared fixture links the
occurrence to its delivery and verifies saved input, tenant and result after
the worker commits. Go creates the scheduler with the installed queue.
[Scheduled job fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/scheduler-v1.json)

For Redis, set `QUEUE_DRIVER=redis` and share `QUEUE_REDIS_URL` and
`QUEUE_REDIS_PREFIX` between the producer and worker. Redis and MariaDB
commit separately. A rejected publication stays visible before the first
attempt. The worker saves the result before acknowledging Redis and uses
the retained outcome to acknowledge terminal redeliveries.

[Versioned lifecycle fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/job-run-lifecycle-v1.json) · [Notes scheduler process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs)

### Cancel a waiting delivery

Notes uses `queue:cancel-delivery DELIVERY_ID` in all three editions.
Successful cancellation returns `{"cancelled":true}`. The run keeps its
original tenant, input and generation. It records a completion timestamp
and a `cancelled` status without adding an attempt. A claimed delivery remains
eligible for cooperative cancellation through the run API.

MariaDB commits the removal with the run's outcome. Scheduled retirement
commits the linked occurrence removal with the same transaction. Redis
removes ready or delayed work and keeps a receipt until MariaDB accepts the
outcome. Retry the same delivery ID after a connection or persistence error.
The shared Notes case rejects the history update and verifies rollback on
MariaDB and recovery using the Redis receipt.

[Notes process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs) · [Schedule fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/scheduler-v1.json)

### Prune recorded job history

Retention compares the run's ULID creation time to the cutoff and preserves
records created exactly at the cutoff. Waiting, running and blocked runs
remain available. Per-type windows override completed and cancelled runs.
Failures use the failed window. Child runs follow their own age and status.

The full policy validates before cleanup. Each batch removes up to 500 runs
with their attempts and events in one transaction. The return count excludes
diagnostic records. The shared cases exercise a rejected batch, concurrent
cleaners and retries through the TypeScript, Go and Rust MariaDB APIs.

The Notes command `queue:prune-runs` uses the default 30-day completed and
cancelled window and 90-day failure window. The process test runs each
edition's normal migration and command against seeded history.

[Retention cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/job-run-retention-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-job-run-retention.mjs)

## Read application configuration

Build settings from an explicit environment source at startup. A reader can
observe changes to its source. The settings already passed into running
services stay as captured for that process.

Raw strings preserve empty and whitespace values. Required strings reject
absence and exactly empty input. Typed readers trim input and treat blank
values as absent. They accept form booleans, finite numbers, integral numbers,
comma-separated lists and JSON. The top-level error names the setting and
expected input.

Dot paths traverse object keys. Arrays return as whole values. Empty path
segments fail. Fallbacks apply only to missing paths. Null, false, zero and
empty strings count as present. Apps own schema and range validation.

| Edition | Environment and application settings |
| --- | --- |
| TypeScript | `createEnv(source)`, `new App({ config })`, `app.config.get(path, fallback)` |
| Go | `config.NewEnv(source)` or `config.ProcessEnv()`, `config.New(values)`, `settings.Get(path, fallback)` |
| Rust | `Env::new(source)` or `Env::process()`, `AppOptions::config_values`, `host.config().get_or(path, fallback)` |

Go and Rust expose a signed 64-bit environment integer reader for native
settings and an integer-number reader for the TypeScript double-precision
contract. TypeScript and Go expose the supplied settings object. Rust gives
callers an immutable view.

Set `DB3_NOTES_ATTACHMENT_MAX_BYTES` before starting Notes. It accepts decimal
whole byte values from 1 to 67,108,864, with a 1 MiB default. The web role
uses the same limit for uploads, captures and generated illustrations.
Supplying an invalid value prevents it from serving. Restart the role to
apply an updated limit.

The [configuration fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/config-v1.json) runs through each
edition's repository and environment API. The durable suite restarts Notes
with a changed limit and tests the exact upload boundary at each boot.
[Go reference](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/config/README.md) ·
[Rust reference](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/packages/app/src/config/CONTRACTS.md) ·
[TypeScript reference](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/config/README.md)

## Create a project from a local release

Stage a Go and Rust candidate from the TypeScript framework checkout.
Use Node.js 24, Go 1.26 or later, Cargo and `tar`. The destination is a new
directory.

```sh
node contracts/stage-native-editions.mjs ../go ../rust ../native-preview
```

The candidate includes a Go module proxy for the framework and its Redis
cache, Redis queue and S3 adapters, plus Cargo archives for `db3-pure`,
`db3-app`, `db3-http-axum` and `db3-ssr-vue`. The manifest records file
checksums and one digest of the shared fixtures, documentation section
registry and TypeScript export catalogue. Both generated apps retain the same
contract digest and carry their matching framework dependencies. The Go module
and Rust app crate each include the pinned embedding vocabulary and its license.
The Go starter uses a project-local module cache so separate archives with
the same preview version can build on one machine.

In a directory where you want to create a project, run the framework creator
with the edition and the candidate path.

```sh
node /path/to/typescript/packages/create/bin/create.mjs my-notes --edition go --release /path/to/native-preview
```

Use `--edition rust` for the Rust version. Follow the generated README to
set up MariaDB, build, migrate, and start the web and worker roles. The
TypeScript edition uses matching local npm tarballs for Create, Pure and App.
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#create-a-project-from-a-local-release) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#create-a-project-from-a-local-release) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#create-a-project-from-a-local-release)

Set `DB3_TEST_DATABASE_URL` to disposable loopback MariaDB and run
`node --import tsx contracts/test-native-consumers.mjs ../go ../rust` for the
native candidate gate. It packs the creator, generates clean apps outside
the framework checkouts and builds them using the packaged dependencies. The
generated Go and Rust projects each run a file-defined agent test against the
bundled contract fixtures. The process case verifies migrations, private note
access, an AI turn completed in a separate worker, live browser-client state,
and retained data after replacing the web process. Each generated app also
lists, queues and completes its scheduled Notes workspace summary. The AI
provider runs on loopback with synthetic responses.

## Install a feature app

Installation validates the feature's declared release, dependencies and
authored migrations before a runtime can admit it. Runtime startup checks the
installed schema. Explicit uninstallation withdraws the feature and retains
its tables, user data and migration history.

A release can keep pending work whose handler remains available. During
offline app changes, Go and Rust check both the job name and payload version
and retire only linked scheduled deliveries that have never started. Active
or uncertain processes block app changes. The shared fixture queues a real
scheduled occurrence and an ordinary delivery, refuses removal while ordinary
work exists, and retires the waiting schedule after draining that work.
[App-owned scheduling fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/scheduler-v1.json)

Go's Notes example installs the optional workspace summary through its
catalogue. The process case starts the web and worker in independent
invocations, checks live-process refusal, disables and re-enables the
feature, uninstalls it, then reinstalls it and reads the saved Notes again.
The packaged Go candidate installs the same feature from its compiled source.
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#install-a-feature-app) · [Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#install-a-feature-app) · [Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#install-a-feature-app)

Go and Rust also support reviewed app expansions while admitted processes
serve traffic. Both check the old release's migration history and declared
job and schedule behavior. The Go Notes process check compiles separate
releases, adds the scheduler index with the older roles still serving,
settles jobs across releases and restarts the older web on the expanded
database.
[Go two-binary Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-go-notes-expansion.mjs) · [Shared migration fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/migration-upgrade-v1.json)

## Install a packaged feature app

Add the chosen release as a direct dependency. The package manager selects the
artifact and records its checksum or integrity in the project's dependency
files. db3 reads the feature's opt-in metadata and uses the selected package
in its app catalogue. Compile the generated Go or Rust catalogue into every
role that uses it. TypeScript reads the same package declaration at boot and
when building the browser entries.

Run `apps:install` with the feature ID after the host schema is ready and its
roles have drained. An upgrade selects the next package version and either
installs it during maintenance or follows the supported expansion path below.
Run `apps:uninstall` with the current feature code in
place before dropping the dependency and rebuilding. A compatible reinstall
uses the retained data and migration history.

The TypeScript package test installs and removes Social from an npm archive.
The Go and Rust case selects two Note Labels releases from a local Go proxy
and a local Cargo registry, checks that stale generated bindings fail, and
builds standalone Notes projects. It installs, upgrades, removes and
reinstalls the feature against MariaDB and checks the retained row. Run
`cargo fetch --locked` in the Rust checkout to cache its pinned dependencies
before running the native case offline.
[Shared package lifecycle fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/feature-package-v1.json) ·
[Native Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-feature-packages.mjs) ·
[TypeScript package test](https://github.com/db3ai/framework/blob/framework-v0.2.0/scripts/tests/framework-app-consumer.test.mjs) ·
[Cargo local registries](https://doc.rust-lang.org/cargo/reference/source-replacement.html#local-registry-sources)

## Open a packaged feature in the browser

Sign into Notes and select an installed app. TypeScript discovers its Vue
entry through Vite. Go and Rust link the prebuilt assets in `db3.feature.json`.
Declare the module in `client.entry`, CSS load order in `client.styles` and
other assets in `client.files`. Paths are package-relative. Export a default
mount function accepting the container and options `path`, `signal`,
`refreshNavigation` and optional `scope`.
Return a cleanup callback for navigation away. Styles load in the feature's
shadow root.
[Dynamic module loading](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Operators/import)

The native package case compares manifests and checks old asset URLs after
upgrade and disable. Pass `--browser` to verify lazy loading, styles,
authenticated note access and view cleanup in Chrome.
[Notes package acceptance case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-feature-packages.mjs)

## Show app navigation for the current viewer

`GET /api/app-navigation` returns uncached navigation for the signed-in
viewer. `GET /api/note-workspaces/{organization}/app-navigation` also checks
workspace ownership. Providers use declared links, supply live links and
accessible counts, or hide their app. Failures and invalid results add the
app ID to `unavailable`. App identity comes from the registry.

In native Notes, choose a workspace under **Installed apps**. Its memo API
and assets check session, ownership and current activation on every request.
Navigation refreshes on scope changes, focus and app callbacks.
[Viewer fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-navigation-v1.json) · [Workspace test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspaces.mjs)

## Inspect the app catalogue

Sign in and get `/api/apps` for `{ apps, canManage }`. The response uses
`Cache-Control: private, no-store` and checks the current viewer's online
management eligibility. Run `apps:list --json` for the same entry shape from
the CLI. An online action returns the entries from the replacement runtime.

Read `manifest.version` for the described source, `installedVersion` for
the last installed or attempted release, `registered` for linked code,
and `ready` for admission in the reporting process. A removed package has
`registered: false` and retains its last installed metadata and data.
Definitions supply model names and tables, public route patterns, durable job
names, and schedule cadences. Go accepts explicit host route descriptions.
Rust projects its controller actions and includes its native intervals.
The Notes workspace catalogue lists seven actions even before installation.
TypeScript loads the bundled feature definition without starting its service.
Resumable offset checks, part writes and cancellations belong to the upload
action. In Rust, mark those streaming handlers with `upload_continuation()?`
to keep the catalogue aligned while retaining the normal route checks.
When an expansion is staged in Go or Rust, `installedVersion` remains the
serving release and `expandingTo` identifies the pending target.
TypeScript retains schedule metadata observed during the installed release's
boot. Earlier receipts may contain only identity, version, state and dependencies.
[Catalogue fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-management-v1.json) · [Retained package case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-feature-packages.mjs)

## Run app lifecycle hooks

An explicit install verifies migrations before retry-safe app setup and publishes
the release after setup succeeds. A refused uninstall preserves enablement.
Admitted processes start dependencies first. Each
start hook registers cleanup immediately after acquiring a resource. Normal
shutdown and partial startup clean up in reverse order.

The shared trace starts a dependency, then fails after a Reports feature acquires
two resources. The tests verify both resources and the dependency are cleaned up.
Go and Rust also exercise transactional setup and withdrawal, failed cleanup
retry and the maintenance guard while cleanup is still unresolved. Go Notes publishes the
workspace summary through its start hook. Rust Notes uses the hook for its
notification listener.
[Shared lifecycle fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-lifecycle-v1.json) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#run-app-lifecycle-hooks) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#run-app-lifecycle-hooks) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#run-app-lifecycle-hooks)

## Manage a feature app online

The Notes control route accepts `POST /api/app-management/{id}/{action}` for
`install`, `enable`, `disable` and `uninstall`. Enable it with
`APPS_MANAGE_ONLINE=true`, the ID of a provisioned, email-verified account in
`APP_ADMIN_USER_ID` and optionally an email pin in `APP_ADMIN_EMAIL`. The
browser sends the configured origin and a session issued within 15 minutes.
The JSON result contains an `apps` array. Use `manifest.id`, `state`, `ready`
and `installedVersion` to identify the feature and observe its result.

One authorized operation closes admission to new app work while admitted
operations finish. A concurrent change gets `409` and new managed work gets
`503` during the drain. Once the action finishes, the host restores services
from durable state. Disabling or uninstalling Workspace Notes makes its
memo route unavailable. Enabling or reinstalling restores the saved memo and
its existing workspace switch. Native Notes runs this control route in its
web-only role and checks for additional runtime registrations before draining.

[Management fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-management-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspaces.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#manage-a-feature-app-online) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#manage-a-feature-app-online) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#manage-a-feature-app-online)

## Activate a workspace feature

An installed feature can declare a scope and default. The host verifies the
actor's access to the scope before reading or writing its switch. A scoped
route checks the feature's effective state before running. Effective state
follows every required plugin at the same scope or an enclosing scope
resolved by the host.

The shared fixture exercises a default-on organization plugin and a default-off
dependent plugin for a hosted app. It checks sibling isolation, refused
parent withdrawal, duplicate requests and a retryable effect failure. Go
and Rust serialize switch changes in database transactions so the switch
and app writes can roll back together.

The Notes process case creates two accounts and three creator-owned workspaces,
installs Workspace Notes through each edition's CLI, checks cross-account and
sibling isolation, and reads the memo after web replacement. It also verifies
the scope and memo survive account merge, withdrawal and reinstall.
Run it from source and installed packages as `auth.workspace-feature-scope.v1`.
[Plugin scope fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-plugins-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspaces.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#activate-a-workspace-feature) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#activate-a-workspace-feature) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#activate-a-workspace-feature)

## Retire storage across releases

Remove the field from the logical schema in a retirement release. It records
the retired object and leaves it on disk. A required column with no default
becomes nullable so newer writes can omit it. The previous release can still
start and read or write the column. It may encounter NULL in new rows.

Commit and apply the retirement release before applying its cleanup on an
existing database. Drain releases that still use the object. Cleanup identifies
the retirement by migration ID and removes the physical storage. The retired
release can still start after cleanup. An older release that needs the removed
column fails its schema check. A fresh database can apply the complete history.

The native Notes case exercises the reviewed artefacts, metadata-only
retirement, premature cleanup refusal, live compatibility, changed migration
metadata and fresh installation. The TypeScript reference exercises the same
two-release boundary through its app migration manager.
[Native Notes migration case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-table-design-release.mjs) ·
[TypeScript migration case](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/apps/tests/AppsRollback.test.ts)

## Reverse an authored app migration

Stop the app's producers and workers and settle outstanding work. Explicit
uninstallation retains the schema and saved records. Schema reversal runs
the latest migration's reviewed down asset and leaves the feature unavailable
until an explicit installation validates and enables it.

The shared fixture persists two Notes records across an additive migration,
an older writer, authored reversal and reinstallation. All three app managers
exercise these steps on disposable MariaDB. Go and Rust also simulate a lost
reversal acknowledgement and verify that repair checks the exact migration
checksum before recording the inspected outcome. The Go process case uses a
third compiled fixture release, runs the native commands and reads the saved
note from the reinstalled app. TypeScript uses Knex's existing migration ledger.
[Migration fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/migration-upgrade-v1.json) · [Go Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-go-notes-expansion.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#reverse-an-authored-app-migration) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#reverse-an-authored-app-migration) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#reverse-an-authored-app-migration)

The Review Labels gate verifies earlier-release admission after expansion.
It drains the roles, reverses the added column and reads the same row and
note after reinstalling.
[Review Labels lifecycle fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-app-migrations.mjs)

## Memoize request lookups

Open a fresh scope for each request. An explicit nested scope starts with its
own seed values and restores the outer scope when it closes. A stored null
is a present value. A loader runs directly when no scope is active.

One in-progress load serves concurrent callers for a key. Success is reused
within the scope. Failure reaches the original callers and allows a retry.
Setting or deleting a pending key changes later reads. The original load
continues for its existing callers. TypeScript can read a pending promise with
`get`. Go and Rust use `remember` to join an in-progress load. Rust retains
the scope during deferred response polling. Go WebSocket messages use the
connection's independent context.

Notes uses scoped bearer verification for authenticated HTTP requests. The
test runs concurrent requests for two accounts and verifies that the next
request observes a committed sign-out. The shared API cases also run through
freshly installed packages.
[Shared cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/request-context-v1.json) · [Source, Notes and package runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-request-context.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#memoize-request-lookups) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#memoize-request-lookups) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#memoize-request-lookups)

## Drain and cancel HTTP work

Tie request-owned I/O to its HTTP lifetime. If the client disconnects, release
that work. When shutting down, close idle connections and refuse new
admission while continuing work already admitted. Go bounds its drain with
`DrainTimeout`. The TypeScript and Rust launchers wait for admitted work.

The Notes fixture interrupts a private import after the source starts
streaming and confirms the connection closes without a partial note. It then
holds a second import through shutdown, verifies admission has closed, and
lets the source finish. After restarting the same project and database,
only the owner can read the complete note.
[Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-link-import.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#drain-and-cancel-http-work) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#drain-and-cancel-http-work) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#drain-and-cancel-http-work)

## Bound request bodies

The matched route can override the host's buffered byte limit. Accept the exact
limit and return 413 for larger declared lengths or counted chunks. Validate
field lengths after parsing.

Check the browser write origin before reading buffered or streamed input.
Notes requires one exact `Origin` matching `APP_ORIGIN`. A rejection returns
403 with `{"message":"Request origin is not allowed."}`, even for an oversized
body. Matched machine and hosted-form routes apply their own authorization.

Notes uses a 96 KiB ordinary JSON limit, 8,192 bytes for imports, 32 KiB for
account preferences and 6,010,000 bytes for workspace file writes. The
workspace routes collect bounded text input and check JSON syntax before
session and ownership checks, including for chunked uploads. Binary
attachments have an independent upload limit. The shared fixture splits
UTF-8 across chunks and checks that rejected writes leave saved records
and file revisions intact.
[Shared cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-http-body-limits-v1.json) · [Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-link-import.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#bound-request-bodies) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#bound-request-bodies) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#bound-request-bodies)

## Build application links

Supply the public HTTP or HTTPS base to the URL service at startup. It uses
the first nonempty value from the explicit base, `APP_URL` and
`PUBLIC_APP_URL`, then falls back to `http://localhost:<port>` for a
configured port between 1 and 65535. The service trims surrounding whitespace
and trailing slashes before validating the selected base.

A relative link keeps the base path. A leading slash starts at the origin.
The service also resolves absolute references using browser URL rules.
Authorize external destinations at the application boundary before using
resolved links in redirects or fetches.

The shared fixture checks origin selection, escaped paths, internationalized
hosts and invalid settings. The Notes recovery worker checks an explicit
`APP_ORIGIN` with both fallback variables set to other URLs.
[URL fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/application-url-v1.json) ·
[Recovery mail check](#recover-a-password-through-mail)

## Import a linked note

Send `POST /api/notes/import` with a Notes session cookie and the application's
origin. Pass a JSON object with a `title` and an absolute HTTP(S) `url`.
The source returns `text/plain` containing nonempty UTF-8 text. The route uses
one five-second deadline and accepts up to 20,000 decoded bytes. On success it
returns HTTP 201 with `note` and `sourceUrl`, the final validated URL.

The client checks redirects and connections against the destination policy.
Private and reserved addresses are denied by default. The server may configure
`DB3_NOTES_IMPORT_ORIGIN` to confine every hop to one exact HTTP(S) origin.
An explicitly configured loopback origin supports an isolated local source.
The current Notes session credential stays at the Notes server.

| Source outcome | HTTP status | Code |
| --- | --- | --- |
| Invalid input | 400 | `invalid_link` |
| Disallowed URL, redirect or redirect limit | 400 | `link_destination` |
| Body exceeds the size limit | 413 | `link_too_large` |
| Source media type differs from plain text | 415 | `link_type` |
| Empty or invalid UTF-8 text | 422 | `link_text` |
| Non-success upstream status or transport failure | 502 | `link_unavailable` |
| Source transfer exceeds the deadline | 504 | `link_timeout` |

Run `node --import tsx contracts/test-notes-link-import.mjs ../go ../rust`
with disposable MariaDB. The case follows a relative redirect and imports UTF-8
and gzip sources. It checks the normal owner and origin rules, refuses a
redirect outside the selected origin and rejects oversized decoded content.
It verifies the upstream connection closes after a deadline or client
disconnect, and that only successful imports produce private notes.
[Source fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-link-import-v1.json)

## Guard browser traffic

Create one proxy per owned Chromium context. The application supplies the
destination policy. The default permits public destinations and validates
the addresses returned at connection time. The proxy forwards HTTP and HTTPS
CONNECT, authenticates Chromium on loopback and keeps its credentials at
the proxy hop. The browser handles redirects, cookies and TLS verification.

Launch Notes' `notes:browser-proxy` command as a private child process.
Read its one JSON record from stdout and pass `server`, `bypass`, `username`
and `password` to the Chromium context's proxy configuration. Use the returned
Chromium bypass setting to route local requests through the guard. Close the
context and the command's stdin after the browser task. An idle connection
expires after 30 seconds by default. `--allow-private` supports trusted local
fixtures selected by the host.

Block service workers and WebSocket routing in the context. Launch Chromium
with `--force-webrtc-ip-handling-policy=disable_non_proxied_udp` and
`--disable-quic`. An isolated browser worker can also use an infrastructure
egress policy. [Chromium proxy settings](https://chromium.googlesource.com/chromium/src/%2B/HEAD/net/docs/proxy.md#overriding-the-implicit-bypass-rules)

The conformance check starts the three Notes proxy commands and an owned
Chromium process with disposable HTTP and HTTPS origins. It verifies the
authentication challenge, redirects, cookies, resource filtering, certificate
verification, private-address refusal and closure of an active TLS stream.
[Browser fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/browser-network-v1.json) ·
[Browser process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-browser-proxy.mjs)

### Capture a rendered page into a note

Send `POST /api/notes/:id/attachments/capture` with the note owner's session,
the Notes origin and a JSON object containing an HTTP(S) `url`. A successful
request returns `201` with `{ attachment }`. The private file is
`page-capture.png`, a 640 × 480 Chromium viewport. Download it through the
ordinary owned attachment route.

Run `npm run --silent notes:capture-worker` from the TypeScript Notes project
with Playwright and Chromium installed. Set `DB3_NOTES_CAPTURE_TOKEN` to the
same private 32–256 character URL-safe token on the worker and Notes host.
Set `DB3_NOTES_CAPTURE_WORKER` on the Notes host to the worker's reported
literal loopback origin. The worker accepts one active capture and uses a
fresh context with the proxy supplied by the app. When configured, the exact
`DB3_NOTES_CAPTURE_ORIGIN` applies to the target, redirect hops, and browser
resources. Only a host-selected literal loopback origin allows a local
fixture. The default destination policy permits public addresses.

Notes authorizes the note before calling the worker, sends the worker a
service token, and retains the Notes session at the app. The capture has a
15-second deadline and is bounded by the attachment limit and a 2 MiB ceiling.
A disconnected requester releases the browser operation. Notes adopts the
file only while the same account owns the note.

The fixture checks real Chromium rendering by reading a pixel set by page
JavaScript. It also checks the owner boundary, exact origin, requests
cancelled mid-capture, notes deleted mid-capture, and private downloads.
[Capture fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-page-capture-v1.json) ·
[Notes capture process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-page-capture.mjs)

## Validate request data

Validate decoded objects against rules on top-level keys. The result keeps
the original types and includes every failed rule. Required rejects missing,
null, empty text and empty arrays. Nullable permits empty text on optional
fields. Text length counts UTF-16 code units. For a public response use
`field`, `rule` and `message`.

Notes create requires `title` and `body`. Patch accepts a subset of those
fields, with at least one supplied. Both reject blank, null, non-text and
unknown fields with HTTP 400 before saving. Limits are 120 and 20,000
UTF-16 units. The session supplies the owner. The durable test sends the same
requests to each server and checks that the saved note and owner survive
rejected writes.
[Rule cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/request-validation-v1.json) ·
[Notes HTTP case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-request-validation.mjs)

## Describe an app API

Notes describes its memo and file routes at `GET /api/note-workspaces/openapi.json`
and renders the same document at `/api/note-workspaces/reference.md`.
Install Workspace Notes and activate it for the workspace before calling the action.
The action path is `/api/apps/workspace_notes/workspaces/{organization}/memo`.
`GET` reads a private memo. Pass `start=2&limit=5` for up to five lines
starting at line two. `start` defaults to one and omitting `limit` reads the
rest of the memo. The published query schema accepts decimal strings. The
action receives bounded integers and selects the lines after checking
workspace access. `PUT` accepts one `text` field and replaces the saved memo.
The save response echoes the input. The stored text follows the memo field's
whitespace normalization.
Both use the Notes session, workspace ownership and effective feature activation.

HTTP, MCP and queued agents share the route's path, query and body parsers.
Parsers can apply defaults and transform values before the handler runs.
They distinguish omitted input from JSON null. An invalid request produces
HTTP 400 or tool refusal text such as `query.limit: Too big: expected number
to be <=50`.

Describe each route with a method, path, summary, risk, response status and
input schemas. The machine document includes `x-db3-risk` and, when offered
as an agent tool, `x-db3-tool`. Binary uploads describe their byte limit
and filename header. File transfers stay outside the tool catalogue.

`POST /api/apps/workspace_notes/workspaces/{organization}/files` authorizes
the workspace before reading the file. Send `application/octet-stream` and
the URI-encoded filename in `x-file-name`. Notes accepts Markdown, text,
PDF and PNG up to 1 MiB. The server checks the extension and signature,
validates UTF-8 text and reconstructs PNGs. Use Rust's `image-processing`
feature for PNG uploads.

A successful upload returns 201 and `file` with `id`, `version`, `name`,
`path`, `mimeType` and `size`. The file appears under `/imports` in the
workspace editor. Same-name uploads get separate IDs and numbered paths.
A refused file returns 400 and leaves no published item or partial bytes.

`GET /api/apps/workspace_notes/workspaces/{organization}/files/{file}`
streams a file from the same private library as the editor and file assistant.
Use an item ID for the latest revision or a version ID to pin the bytes.
`?about` returns the selected revision and its history, including the
conversation and run when an agent wrote it. `?download` requests a
browser download. The response uses the saved media type and filename.
HTML and SVG carry a sandbox policy.
Go and Rust read version creation times from the timestamped file IDs.

[Shared API fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-route-tools-v1.json) ·
[Input cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-route-inputs-v1.json) ·
[Upload cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-route-upload-v1.json) ·
[Download cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-route-download-v1.json) ·
[Notes API and tool test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-route-tools.mjs)

## Handle HTTP failures

Set `DB3_NOTES_HTTP_ERROR_BOUNDARY=1` on the Notes web role to use the shared
error envelope for ordinary 5xx responses. In production, staging, and unset
or unrecognized environments, it sends the original failure status with
`Cache-Control: no-store` and the following envelope.

```json
{"error":"server_error","message":"Unexpected server error","reference":"01ARZ3NDEKTSV4RRFFQ69G5FAV"}
```

The private log and optional observer record the same ULID, request, status
and original cause. A recorded internal failure produces a private 500 even
if the action returns 2xx or 4xx. Deliberate client errors keep their status
and public message.

Ordinary Notes returns `Payload too large.` for a buffered overflow and
`Invalid request.` for empty or malformed JSON. Protected Notes returns
`request_failed` and `bad_request` respectively, with fixed parser messages.
These client responses carry no support reference. The fixtures check origin
refusal first, declared and counted overflows, and both JSON errors.

`dev`, `develop`, `development`, `local`, and `test` can expose a diagnostic
message. The fixture checks a failed SQL query and an explicit 503 in both
production and development.

When the database connection drops, `/health` returns 503 and an
authenticated note read returns 500. Production returns a support reference for
each and retains the underlying authentication failure in the private log.
Development keeps the readiness check's safe body and can expose the read's
diagnostic message. The same session reads the saved note after the database
returns, without restarting Notes.

The workspace case temporarily blocks its disposable media directory. A
valid revision request returns a private 500, and the support record keeps
the underlying I/O error. The last committed version stays readable after
storage is restored, and retrying the revision succeeds.

Use the boundary before committing an HTTP response. Successful streams remain
incremental. A failure that arrives after commitment ends the response under
the stream or upgraded connection's own protocol.
[Shared HTTP failure fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/http-errors-v1.json) ·
[Process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-http-errors.mjs)

## Read JSON in the browser

Open `/api/config` directly in a browser. A GET with
`Sec-Fetch-Mode: navigate` receives indented JSON. Other requests keep their
original spacing. Eligible GET responses add `Sec-Fetch-Mode` to `Vary` so
caches can separate the representations.

Formatting preserves status, content type and serialized number and string
tokens. The framework applies it after the buffered HTTP error boundary.
Streams, downloads, encoded responses and bodies carrying integrity headers
keep their original bytes. Input, nesting and expanded output are bounded.

The HTTP fixture checks the readable and compact responses for an owned note
and inspects the readable production error after a failed note read.
The page fixture also checks the wire response from a real Chromium navigation.
[HTTP verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-http-errors.mjs) ·
[Browser verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-page.mjs)

## Render a private note

`GET /notes/:id/view` reads a saved note with the viewer's live session and an
owner predicate on its ULID. It returns HTML with the following responses.

| Viewer and note | Status | Document title and heading |
| --- | --- | --- |
| Owner with a saved note | 200 | Saved title |
| Viewer without a valid session | 401 | Sign in to view this note |
| Signed-in viewer with a foreign, missing, or malformed note ID | 404 | Note not found |

The document includes `Cache-Control: private, no-store`, `Referrer-Policy:
no-referrer`, and `noindex, nofollow` robots metadata. The owner receives the
current body as escaped plain text with its line breaks. The page loads without
client scripts or browser hydration state. The 404 document is identical for
foreign, missing, and malformed notes.

Run `node --import tsx contracts/test-notes-page.mjs ../go ../rust` with a
disposable loopback MariaDB server in `DB3_TEST_DATABASE_URL`. The case checks
concurrent reads with two accounts, fresh content after an edit, session revocation,
and a 404 after deletion. Add `--browser` to check the same page in Chromium with
JavaScript disabled and through the Vite development proxy for TypeScript.
[Shared rendered pages fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-rendered-pages-v1.json) ·
[Process and browser verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-page.mjs)

## Render a public guide

The Notes guide owns `GET` and `HEAD` on `/guide` and its descendants. The index
and `/guide/notes-assistant` return 200 with the same copy for signed-out and
signed-in viewers. A trailing slash or query string keeps the canonical URL
stable. Canonical links and Open Graph URLs come from `APP_ORIGIN`. The article
also includes an `Article` JSON-LD object. Its response uses
`Cache-Control: public, max-age=300, stale-while-revalidate=3600`.

Unknown guide paths, including nested paths and a long slug, return an HTML 404
with `Cache-Control: no-store` and `noindex, nofollow` in both the document and
`X-Robots-Tag`. `HEAD` preserves status and response headers and sends an empty
body. Other route prefixes retain their own 404 behavior.

The shared head fixture checks typed attributes, allowed links, same-origin
scripts, escaping and lossless structured data. The Notes process fixture also
checks forged host headers, concurrent reads and navigation with JavaScript
disabled. Run it with disposable MariaDB as described for the private note.
[Shared head fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/document-head-v1.json) ·
[Process and browser verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-page.mjs)

## Load assets from a build manifest

All three editions consume the same ordered mapping of rendered module IDs to
public files. A request starts with its existing head links. The renderer's
module order governs new links. Each file becomes a root-relative URL and is
appended once. CSS becomes a stylesheet, JavaScript becomes a module preload,
and supported font and image files use their resource preload types. Disabling
JavaScript preloads leaves the other links available.

The Notes guide bundle is compiled from Vite's CSS entry output. `/guide` and
its rendered 404 use the base stylesheet. The assistant article adds a second
stylesheet. Every linked file is served byte-for-byte from the same release
with `Cache-Control: public, max-age=31536000, immutable`. An unknown build file
receives an uncached 404. The browser fixture verifies the styles with scripts
disabled. Rust's embedded Vue workspace reports used modules alongside its
HTML and uses them to link its client stylesheet.

The build command `npm run build:notes-guide --workspace db3-starter` updates
the TypeScript bundle. `node contracts/sync-notes-guide.mjs ../go ../rust`
copies the built bytes into the native source checkouts. `--check` validates
the three copies. Native builds embed those bytes with their usual toolchains.
[Shared manifest fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/vite-ssr-assets-v1.json) ·
[Process and browser verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-page.mjs)

## Develop with live browser assets

Start the Notes web development command and open the Vite origin. App routes
use the normal Notes authorization, including API mutations, private HTML
and application WebSockets. Vite serves its browser client and source
modules on that origin. Editing browser source sends a Vite update or reload
through its socket, and the existing session can still read a saved note.

The TypeScript development launcher runs Fastify through `tsx watch` alongside
Vite. In Go and Rust, `npm run dev` builds with `local.build` and starts
`local.processes.web` from `db3.app.json`. Vite forwards app routes to the
loopback web listener. It serves browser source under `/_db3/vite/` and
loads the current configured server entry for development renders. App handlers
supply authorized page data through a Unix socket in a private temporary directory. Rust uses the
same projection for the render and its browser hydration. The native
release commands use their compiled browser assets.

The native launcher receives source and compiler-manifest changes from
Vite's filesystem watcher. It coalesces a save into one build and continues
serving requests with the active binary while compiling. After a successful
build it replaces the web process and tells Vite to refresh the browser at
readiness. A save observed during compilation queues another build before
handover. Compile errors leave the active preview available. Startup failure
restores the last ready binary. Schema migrations run as a separate command.
`npm run dev -- --prebuilt` serves the selected binary with live browser assets.

The shared process test opens both WebSocket protocols through each Vite
origin, checks an authenticated private page and a refused cross-origin
write, edits a loaded source module, and verifies the Vite change event and
the saved note. In Rust the next HTML render also includes the new source.
Use `--browser` to verify the live edit and retained session in Chrome. The
same run closes each development host while the browser is still connected.
Use `--native-reload` to edit the native Notes source, verify that a compile
error leaves its app socket connected, and confirm replacement and rollback
against the same signed-in account and saved note.
[Process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-vite-development.mjs) ·
[Build ordering case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/tests/native-development-web.test.mjs) ·
[Vite backend integration](https://v8.vite.dev/guide/backend-integration)

## Application logging

The same process settings configure all three Notes web roles. Use
`PLATFORM_LOG_SOURCE` for the app name, `PLATFORM_LOG_LEVEL` for the minimum
severity, and `PLATFORM_LOG_FORMAT=json` for machine-readable console output.
`PLATFORM_LOG_FILE` appends JSON lines and creates the parent directories.
`PLATFORM_LOG_FORMAT=pretty` formats the console only. `auto` uses readable
output on development terminals and JSON on pipes.

Set `PLATFORM_LOG_DEVTOOLS=1` to send records to Devtools. Set
`PLATFORM_DEVTOOLS_EVENTS_URL` to select the intake. Devtools receives bounded
batches using the existing event envelope and attempts a bounded drain at
shutdown. Console and file logging continue if the intake is unavailable.
Use `PLATFORM_LOG_LEVEL=silent` to disable delivery.

An explicit transport list replaces the default destinations. An empty list
disables output. Each destination applies its threshold after the global
filter. A custom factory receives only redacted JSON through its writer.
Shutdown drains accepted records and closes owned destinations. Email defaults
to errors and fatal records, with up to 100 outstanding and 60 per minute.

For a local example set `DB3_NOTES_LOG_DIRECTORY` to a private directory,
`DB3_NOTES_NOTIFICATION_OUTBOX` to a separate private directory and
`NODE_ENV=development` on the loopback Notes host. With an info minimum,
requests go to `application.jsonl` and the custom `incidents.jsonl` journal.
The console starts at warning. The outbox captures operator error emails
as local JSON previews. Match their support references to the log records.

Structured records carry `level`, `time` in epoch milliseconds, `msg`,
`source`, `environment` and `pid`. Use `reqId` to match arrival, exchange,
completion and server failure records. Notes redacts credential fields before
its destinations receive them. Development previews are bounded, and Notes
excludes credential workflows and file routes from body capture.

An app can mark a route's whole request body secret. When the capture policy
includes that route, the body record uses `kind: "hidden"` and keeps the
request ID and status on console, file and Devtools. The handler reads and
validates the submitted input as usual. A host can opt in to hidden markers
for excluded routes in request-only logging. The Notes case saves a memo with production
request capture enabled. In development it excludes the complete memo
exchange, which includes the saved text in the response. Ordinary body
capture is checked in both environments.

[Shared Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-logging.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#configure-application-logs) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#configure-application-logs) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#configure-application-logs)

## Application readiness

`GET /health` returns `status`, `service`, `timestamp` and `checks`.
Each check has a `status` and nonnegative `durationMs`, and may include a
public `message`. A missing service name becomes `application`.
The response uses `Cache-Control: no-store`.

Named checks run concurrently, with a default three-second deadline per
component. The most severe state determines HTTP status. `ok` and `degraded`
return 200. `unhealthy` returns 503. Errors and timeouts produce the public
message `Health check failed.` Expose diagnostics through application logs.
Notes runs `SELECT 1` and reports both `application` and `database`. The HTTP
error boundary replaces unhealthy reports with the support envelope in
protected environments. The status and `no-store` header remain available to
probes. Go Notes also serves the `{"ok":true}` response used by existing
`/healthz` probes.

[Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#check-application-readiness) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#check-application-readiness) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#check-application-readiness)

## Inspect a database queue

Cloud's **Developer** tab shows waiting, running, delayed and failed MariaDB
deliveries and recent worker observations. Open the failed count for grouped
diagnostics. Use its failure ID with the app's `queue:retry` command.
Apply the native queue expansion to record when new attempts start.
Older attempts and failures can have an unknown time.

Run the Notes notification fixture with `--cloud` and `DB3_CLOUD_CHECKOUT`
to verify Cloud readback during a simulated provider call and after replay.
[Shared test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs)

## Inspect reverse proxy routes

Read the Nginx configuration text to assemble a release route inventory.
The parser collects upstreams and their distinct hosts, HTTP and HTTPS proxy
targets, and direct locations in each server. It keeps server and location
order, removes numeric ports from hosts and retains a variable target on its
location. A named fallback comes from `error_page` and a static response from
`return`. Host matching to deployment processes is a caller decision.

Use `upstreamRole` in TypeScript, `network.UpstreamRole` in Go and
`db3_app::network::upstream_role` in Rust. A final `active`, `live` or
`current` segment identifies the active upstream. `previous`, `standby`,
`backup` and `old` identify the preceding upstream. Other names are direct.

The `notes:proxy-routes` command reads the snapshot from standard input and
prints JSON with `routes` and `roles`. The fixture also passes the same release
config through Cloud's process inventory function and verifies its route map.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-proxy-routes-v1.json) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#inspect-reverse-proxy-routes) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#inspect-reverse-proxy-routes) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#inspect-reverse-proxy-routes)

## Cloud release roles

The release profile names a migration and the processes that use its schema.
`database.migrate` accepts a package script name or an array containing the
program and its arguments. The release agent runs it in the release image,
using the ConfigMap and Secret assigned to that environment. The process
profiles supply the web command, port, health path and optional worker commands.

The local fixture runs Cloud's rendered commands using source and fresh Notes
projects on disposable schemas. It starts web and worker roles, checks health,
and saves a private note with an attachment. The note stays available during a
failed migration. The replacement runs a successful migration, then reads both
the note and attachment, as does the earlier web role after restart. All three test secure session
cookies against a configured HTTPS origin. On a private Cloud service origin,
each web role rejects sign-in from the public origin, issues a usable HttpOnly
session, reads the saved note and revokes the session at logout. Rust uses its
checked-in release profile and checks for the hosted account form.

Set `DB3_TEST_RUST_PREVIOUS_BINARY` to the compiled Notes 0.1.1 release with
compatibility-aware runtime admission. The fixture then runs its web and worker
roles through the 0.1.2 timestamp migration, writes through both web releases,
and restarts both 0.1.1 roles against the 0.1.2 schema. The older binary can read
notes saved by either release. The fixture uses loopback settings for that older
binary. The authored SQL reversal is checked separately against disposable MariaDB.
[Release fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-release.mjs)

The Go and Rust image cases accept Linux ARM64 and AMD64 builds. They use the
same disposable Docker network, registered owner, workflow receipt and storage
assertions. They run the listing command with no network, then run Cloud's
migration, web and worker commands under its memory and privilege limits. A MariaDB
event signals the workflow commit, and the fixture verifies its durable output
and idempotent receipt. A replacement web container reads the original note
and its private attachment. The Go case also starts the combined profile and
checks sign-in using an origin shaped like a private Cloud service. The Rust
case records the independent simulated AI summary.

Supply an earlier local image built for the same architecture to rehearse binary
rollback. The fixture applies the earlier migration before the candidate's,
then starts the earlier web and worker roles after testing the new release.
The same session can read the saved note and attachment, a repeated webhook
returns the original workflow receipt, and the earlier worker completes a new
delivery. Both images use the selected release profile, database and storage
mount throughout the rehearsal.

```sh
docker --context default build -t db3-go-notes-test ../go
docker --context default build -t db3-rust-notes-test ../rust
DB3_CLOUD_CHECKOUT=/path/to/db3.ai DB3_TEST_DOCKER_CONTEXT=default \
	DB3_TEST_GO_IMAGE=db3-go-notes-test DB3_TEST_RUST_IMAGE=db3-rust-notes-test \
	node contracts/check-editions.mjs ../go ../rust --images
```

Both native Dockerfiles default to two compiler jobs. Pass
`--build-arg DB3_BUILD_JOBS=1` to `docker build` on a memory-constrained builder.

Use the name of your local Docker context in place of `default` if needed.
Set `DB3_TEST_GO_PREVIOUS_IMAGE` or `DB3_TEST_RUST_PREVIOUS_IMAGE` to add the
rollback rehearsal to `--images`. To test a single image, run
`test-notes-image.mjs` with the preceding local tag as the optional fifth argument.

```sh
node contracts/test-notes-image.mjs /path/to/db3.ai ../go db3-go-notes-test default db3-go-notes-previous
```

[Linux image fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-image.mjs)

### Expand a schema before replacing the runtime

Review additive migrations against the previous release's reads and writes.
Keep the API generation, dependencies, jobs and schedule bindings compatible.
Go and Rust run `apps:expand APP` from the new build while the old web and
worker serve. After verification, both builds can start on the expanded schema.
TypeScript checks earlier-build admission after an additive `apps:install`
performed during stopped maintenance.

An interrupted native expansion keeps the serving version in the catalogue
and reports `expandingTo`. Fresh admission and online app changes wait for
recovery. Use the exact target's declarations and checksum to acknowledge an
inspected migration, then finish the expansion. A running process continues
to serve during inspection. The host also fences expansions during an admitted
online app drain.

The standalone native fixture keeps the previous web and worker running
through an additive Note Labels upgrade. The previous web edits a saved
note, the new web reads it, and the previous worker handles a summary queued
by the new build. The worker also completes the installed package's own
versioned job through direct dispatch and a manual schedule. The previous
web then restarts on the expanded database.
[Packaged Notes rollout](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-feature-packages.mjs) · [Migration fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/migration-upgrade-v1.json) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#expand-a-schema-before-replacing-the-runtime) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#expand-a-schema-before-replacing-the-runtime) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#expand-a-schema-before-replacing-the-runtime)

### Dock project profile

Dock accepts npm scripts or `local.processes` entries keyed by role name.
Each entry is an executable and its arguments, run from the project folder
without a shell. A project with no `package.json` supplies a command for every
role. Each native start loads the project's `.env`. The release still uses the
top-level `processes`, `database.migrate` and `agents` commands in the image.

`local.agents` can declare a `list` command that returns the version 1 agent
catalogue and a `run` command implementing the [console run contract](#run-an-agent-from-the-console).
An optional `history` command exposes the application's saved activity to the
local operator. Its read-only operations write a single JSON object.

| Arguments appended to `history` | Response |
| --- | --- |
| `conversations NAME LIMIT` | `{ "conversations": [...] }` with the latest conversations and message counts |
| `messages CONVERSATION_ID` | `{ "messages": [...] }` with saved text and tool activity in conversation order |
| `last-run NAME` | `{ "lastRun": {...} }` with the latest effective model, instructions and tool names, or `{ "lastRun": null }` |

The transcript preserves the order of user messages, tool results and assistant
responses. It may include saved system messages. Read the effective prompt
for the latest run via `last-run`.

Dock imports all three projects, starts the TypeScript dev script and native
roles, checks readiness and stops the processes. The fixture streams and
resumes an agent through Dock and reads its MariaDB history. Closing a native
response cancels the provider request and releases the conversation writer.
[Dock fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/notes-dock-fixture.mjs) · [Source and package gate](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-agent-run.mjs)

### Studio development profile

On checkout, `local.runtime` selects a configured `go` or `rust` compiler
image. Studio executes the literal argument arrays in `local.build`,
`local.migrate` and `local.processes` inside the workspace. Its independent
check runs `local.test`, restarts the built roles and probes the web process's
health path. The optional `local.ready` line signals web readiness.

The development database and compiler caches live on the workspace volume.
Notes attachment files and the workspace key stay outside the native source
tree. The TypeScript starter serves Vite on Studio's assigned preview port and
proxies the app API on loopback. Git-ignored `dist-server`, `bin` and `target`
outputs stay out of source snapshots when they contain no tracked files.
The fixture edits the preview in each edition and verifies the saved note and
source export. The native check rebuilds from the edited source and keeps the
working preview available if a later build fails.
[Notes development fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-studio.mjs)

### Configure coding tools

Generated projects carry an `AGENTS.md` block tied to their installed
framework guidance. Run `db3-agents` without flags to add the block and
`--update` to refresh it. `--check` verifies one intact block and
`--target PATH` selects another file. `--instructions` prints the guide
from the same package as the command.

The same markers work when an app changes editions. Existing project text
stays outside the managed block. Ambiguous markers fail validation before
writing. The packaged native starters include a readable copy of their
framework guide under `framework-preview/`. The shared package case checks
each starter's preinstalled `AGENTS.md` against its own command.
[Shared verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-agent-instruction-scaffold.mjs)

### List a release's agents

The profile's `agents` field accepts an npm script name or image command. The
fixture runs the rendered listing command with unusable app settings, then
passes the output to the same parser the Cloud agent uses. The version 1
catalogue describes the code-based `NoteAssistant` and the `files+code`
agent `note-review`. Only the excerpt word-count tool is selectable independently.
The Note Review entry includes the source file revision, `instructions: null`
for its computed prompt and the list of fields controlled by code.
[Agent catalogue case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-agent-catalog-v1.json)

## Select a cache store

The application selects one declared store by name, with bounded memory as
the default. Store selection and Redis URL and namespace trim ECMAScript
whitespace. Unknown stores fail resolution. Only the selected store opens.
Include the authorized scope in private keys and invalidate after commit.

In Notes, set `DB3_NOTES_CACHE_STORE=memory` or `shared`. When this setting
is absent, existing Redis settings still select the shared store. The shared
tests verify named selection, isolated namespaces and JSON writes and
factory results larger than 64 KiB. Go accepts an explicit value byte limit
through `MaxValueBytes`.
[Memory cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-memory-v1.json) · [Redis cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-redis-v1.json) · [Value size case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-value-sizes-v1.json)

### Share memory cache values

By default, writing or reading a JSON value creates an independent snapshot.
Opt into shared values for edits visible to the owners of a process-local
handle. Replacement, expiry and eviction detach the key from earlier
handles. Go and Rust use synchronized handle APIs alongside snapshot methods.
In Notes, `DB3_NOTES_CACHE_CLONE=false` selects shared values with the memory
store. Each process retains its own cache.
[Ownership cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-value-ownership-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-cache-ownership.mjs)

### Derive cache lifetimes from values

The TTL policy receives a successful factory result. Zero disables expiry,
including when the store has a default TTL. The refresh threshold policy
receives the value from a cache hit. An existing value with less time left
than its positive threshold is returned while one factory refreshes the key
within the process. Entries without expiry stay available until invalidated
or evicted. Use quick, side-effect-free policies.

Notes uses five seconds for an empty count and thirty seconds for a populated
count. Populated counts can refresh in the last two seconds. All three
editions use the same fixture on memory and Redis. The Notes outage test
checks both lifetimes on the running Redis store after reconnect.
[Shared cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-value-policy-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-cache-outage.mjs)

### Invalidate a cache key

`cache.forget(key)` in TypeScript and Rust and `cache.Forget(store, key)`
in Go return `true` when the selected policy accepts invalidation. A key can
already be absent. Bypassed Redis failures also acknowledge the operation.
Strict policies surface refusals, and invalid keys return errors.

In the TypeScript publication policy, invalidation, clearing and explicit
replacement take effect immediately. An accepted factory can publish later.
If invalidation turns a cached hit into a miss, a foreground load can run
while the older refresh is still pending. Whichever publishes last supplies
the next cached value. The fixtures release an older refresh after a new
miss publishes, and share the Redis namespace with a peer.

Use `AllowInFlightWrites: true` on Go memory or Redis options or call
`with_in_flight_writes()` on a newly opened Rust cache to select this policy.
The native default fences pending local publications. Go Redis also fences
across processes. Notes uses the compatible policy in all editions.
The trusted console uses `app().cache.forget(key)`
in TypeScript and `app().call('cache:forget', key)` in Go and Rust. Select the
same Redis store as the web role when invalidating a shared projection.

[Invalidation cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-invalidation-v1.json) ·
[Redis refusal cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-redis-failures-v1.json) ·
[Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-cache-outage.mjs)

### Use portable cache keys

Memory and Redis operations apply ECMAScript trim to both ends of each key.
U+FEFF is trimmed. U+0085 and zero-width space are significant. An empty
result is invalid. The framework preserves long UTF-8 keys in full.

Earlier entries using the same normalized spelling remain readable. To
inspect or retire an earlier native Redis key with a literal U+FEFF edge,
pass its exact stored spelling to Go's `GetStored` or `ForgetStored`, or
Rust's `get_stored` or `forget_stored`. Those operations stay within the
selected store and preserve its failure policy. Earlier spellings folded
by Unicode trim share one stored key. Use trusted application metadata to
identify a retained key, or clear the owned namespace and refill it.

[Key cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-keys-v1.json) · [Source and package runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-portable-cache-keys.mjs) ·
[Notes console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-cache-outage.mjs)

## Shared Redis cache

Two instances of the same edition and namespace see the same JSON values.
A miss differs from JSON null. Writes respect TTL, and deleting a key makes
the next read miss across both instances. Clearing an isolated namespace
preserves values in a distinct namespace on the server.
[Redis cache cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-redis-v1.json)

Notes uses `DB3_NOTES_CACHE_URL` and `DB3_NOTES_CACHE_NAMESPACE` to share an
owner-scoped `GET /api/notes/stats` projection. The reference case warms both
processes, creates a note on one, deletes it on the other, and checks each
change from its peer while a second owner's count stays private. Use an
edition-specific namespace when more than one runtime uses the same server.
Each edition owns its Redis key and value format.
[Notes process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs)

### Redis cache failure policies

An explicit policy connects on demand. Failed Redis reads are cache misses,
so the cache-through operation can call its source. Write and delete
operations report a connection failure if either strict option is true.
Only the command error option reports a command refused by a connected
server. Namespace clearing is best effort. Invalid inputs and source
failures still return errors.

TypeScript configures `throwOnConnectError` and `throwOnErrors` on the Redis
store. Go sets `RedisOptions.Failures`. Rust calls
`Cache::configured_with_redis_policy`. Set both options to false to bypass
Redis failures, or both to true to require successful writes. Native code
that omits the policy uses the existing eager cache constructor.

Notes selects these policies with `DB3_NOTES_CACHE_FAILURE=bypass` or
`strict`. Bypass mode reads the owner count from MariaDB during an outage.
If an invalidation is missed, an older cache entry can live until its TTL.
The app fixture starts during an outage, reconnects and checks the repopulated
namespace. It also exercises strict failure over the same HTTP route.
[Shared failure vectors](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/cache-redis-failures-v1.json) ·
[Notes outage verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-cache-outage.mjs)

## Shared Redis queue

For 0.2.0 use the same Redis database, prefix, queue, job name and JSON
payload contract in all three editions. The [upgrade guide](#upgrading-a-shared-redis-queue)
covers migrations from earlier releases.

Producers submit a job envelope and an optional delay. Workers
claim one job, then renew, complete, release, defer or record a terminal
failure against the reservation. Deferring refunds an attempt. A new
reservation always gets a new token, and Redis time bounds its validity.
Delivery is at least once. Give external effects their own idempotency keys.

The transition scripts preserve submitted JSON, including nested empty
arrays and large valid JSON integers. The first claim reads the stored
attempt count and records the lease before removing the ready entry.
Application payloads stay opaque to the broker and reach the worker unchanged.
The fixture sends Notes preview jobs from Go through a TypeScript retry into
Rust settlement. TypeScript and Go read the terminal failure and successful
receipt. The suite reclaims an older TypeScript queue record and checks stream
wakeups and lease expiry.
[Notes queue fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/redis-queue-v1.json) ·
[Shared transition source](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/queue/drivers/redisQueueScripts.ts)

Worker pools rotate among eligible queues, keep one blocking wait per idle
pool, renew active leases and drain admitted work on shutdown. A worker can
retain a bounded JSON result with a positive lifetime. Completion stores
the original envelope and result in one fenced Redis operation, then sends
the job ID to `<prefix>:results` as a best-effort notification. Inspection
reads the current envelope or retained receipt without granting lease ownership.

Use the same application prefix and payload definitions when workers share
a Redis queue. Drain workers on older driver revisions and upgrade queue
operators before sharing the prefix. The current drivers can read pending
and expired records written in the older layout. Notes' HTTP flows and
durable conversations use SQL for transactional dispatch and settlement.

### Notes queued preview

Configure `DB3_NOTES_QUEUE_URL` and an isolated `DB3_NOTES_QUEUE_PREFIX`
on the Notes processes. The prefix can contain up to 200 ASCII letters,
digits, underscores and hyphens. `DB3_NOTES_QUEUE_WORKERS` defaults to `2`
and accepts `0` through `64`. A process with `0` workers can still accept
jobs and serve receipts. Use private Redis or Valkey with persistence and
an eviction policy appropriate for jobs and receipts.

Send `POST /api/notes/{id}/previews` with the Notes session and configured
`Origin`. The server returns `202` with `{ "id": "1", "status": "queued" }`.
The job carries the owner and note IDs. The worker rechecks that scope and
reads the saved note at execution time.

Read `GET /api/notes/{id}/previews/{preview}` with the same session.
`queued` covers pending work, active attempts and scheduled retries.
`succeeded` includes `preview.title`, `preview.excerpt` and `preview.bodyBytes`.
The excerpt is the first 160 Unicode scalar values and the byte count is
the length of the full body in UTF-8. Success receipts expire after ten
minutes. A terminal failure among the latest 50 failures returns `failed`
with no diagnostics. The route returns `404` for unavailable results and
when the current owner or note scope differs. Responses use `Cache-Control: no-store`.

The shared HTTP test uses a producer-only process and a separate worker in
each edition. It checks authorization, an edit between acceptance and
execution, the [WebSocket receipt notification](#push-results-from-a-separate-worker),
and receipt access after the worker exits.
Run the edition gate with `--durable --redis` to include this case.
[Notes HTTP fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs)

## Field-composed records

Define logical fields and the columns they own. Each record binds independent
field state. Application input, stored SQL values and public display can have
different representations. Passwords stay out of public projections, and an
avatar keeps its media ID in SQL while the app provides the appropriate URL.

TypeScript defines these models with `ActiveRecord.define()`. Rust uses
`Model::new` with field definitions and binds a record with `create`. Go
uses `db.DefineModel` and binds a record with `model.New(conn)`. The app owns
the request-fillable list, the trusted owner and its query scope.

The owned Notes routes exercise create, read, partial update and delete on
the same application path. The Go durable field case also checks password
state after a rejected write, omitted versus null fields, reads of older UTC
timestamps and scoped rollback through MariaDB.
[Field values](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/field-values-v1.json) ·
[TypeScript model guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/db/README.md)

## Store flags and counts

Declare Boolean and integer fields on the model. Boolean fields accept
booleans, numbers and common form strings such as `yes` and `off`. Integer
fields truncate fractions toward zero and accept decimal, hexadecimal, octal
and binary text. Empty or unrecognized input becomes null. A required
field rejects null, and an integer can set inclusive bounds for new writes.

Literal defaults apply on creation and to legacy SQL nulls. An explicit
nullable assignment still writes SQL null. Existing stored integers remain
readable after adding a tighter application bound. Query predicates use the
same conversion policy as assignment. Go and Rust preserve native 64-bit
storage values. Use JavaScript-safe integers for portable JSON numbers.

The durable test generates each schema, verifies SQL defaults and reads
every writer's rows through the public model APIs.
[Inputs and expected values](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/numeric-model-fields-v2.json) ·
[MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-numeric-model-fields.mjs)

## Store decimal values

Numeric decimal fields use DECIMAL(12,4) unless the model specifies precision
or scale. They accept finite numbers and numeric text. Required fields and
assignment bounds are checked before writes. MariaDB rounds excess fractional
digits to the column scale, with ties away from zero, and rejects overflow in
strict mode. The reloaded record exposes the stored value as a JSON number.

App defaults retain their declared value. SQL defaults are rounded to the
column scale. A nullable assignment writes SQL null, and a configured default
can supply its public value. Existing decimal values remain queryable after
tightening an assignment bound. Prepared parameters preserve decimal rounding
and lookups between adjacent stored values.

The shared MariaDB case covers review confidence, backup log positions and
large measurements. It verifies each producer's schema, reciprocal reads and
the previously saved row after an overflowing update.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/numeric-model-fields-v2.json) · [Durable check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-numeric-model-fields.mjs)

## Generate numeric primary keys

MariaDB allocates the unset unsigned `BIGINT AUTO_INCREMENT` key. The saved
record gets its ID for updates, lookups and links. Links inherit the key's
type. Imports can supply a positive ID. SQL mode governs inserted zeroes,
and legacy zero keys remain readable. Callers own transaction rollback.

Go and Rust retain unsigned 64-bit IDs. TypeScript requires safe integers.
An out-of-range result signals an acknowledged insert and prevents replay.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/generated-numeric-ids-v1.json) · [Durable check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-numeric-model-fields.mjs)

## Declare choice fields

Declare an ordered list of stored tokens. The application stores them in a
VARCHAR column and publishes the order under the physical column in Cloud's
database metadata. Model request validation checks tokens exactly as declared.

Trusted assignment, stored text and query values use the field's conversion.
It trims surrounding whitespace by default and can match without case while
keeping the declared spelling. Unknown or empty input resolves to an allowed
literal default or null. Required fields reject a missing value, and write
bounds use UTF-16 length. Older values remain readable and queryable by the
current field rules after a write bound changes.

New records and legacy SQL NULLs use the configured default. Literal defaults
also appear in the schema. A default factory supplies application values.
SQL predicates compare stored tokens. Model reads compute the fallback.
[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/choice-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-choice-fields.mjs)

## Store UUID text

UUID fields default to `CHAR(36)` and preserve letter case. With a version 4
default factory, the workspace gets its ID before insert and keeps it across
renames and linked runs. A literal default can appear in the schema. Supply
the ID when importing a workspace.

Assignments trim surrounding whitespace by default. New writes and request
validation check the declared UUID format, including versions 1 through 5
and the UUID variant. Reads preserve saved text. Predicates apply field
conversion and let callers look up previously stored values such as version
7 IDs. A relation inherits the referenced key's storage type.

The shared Notes fixture exercises these rules on MariaDB with mapped
workspace keys and a stored relation.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/uuid-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-uuid-fields.mjs)

## Store structured JSON

Cloud uses a JSON editor for `JSON`, `TEXT` and `LONGTEXT` fields. Inputs can be
decoded values or JSON text. Invalid documents fail assignment. Required fields
reject null and empty strings. App defaults apply to new rows, SQL NULL loads
and empty public values. A null predicate selects SQL NULL.

Reuse a loaded object in a field lookup. JSON text uses TypeScript number
formatting. Array index keys come first, other keys retain document order,
and duplicate keys take the last value. Pass ordered text to choose key
order across languages. MariaDB compares serialized text using column
collation. Stored spacing and key order affect matches. Notes verifies
decoded maps, reloaded values, older rows and reports larger than `TEXT`.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/json-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-json-fields.mjs)

## Normalize string lists

Use a JSON-backed list for Notes review tags. The model accepts decoded arrays,
comma- or newline-delimited text, and JSON array text. Decoded arrays keep
string items. JSON array text applies JavaScript string conversion to its
items. The field trims labels, collapses whitespace and keeps the first
spelling of case-insensitive duplicates.

Each record starts with an independent empty list unless it has an app default.
A configured limit truncates normalized input by default. Strict overflow
rejects the write. Request validation checks the array's original item count
before model conversion. Field-aware lookups can match an older list above
the write limit. A null lookup value matches an empty JSON array. Use the
explicit SQL null predicate for database NULLs.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/list-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-list-fields.mjs)

## Store review URLs

Use a URL field for a Notes review's optional source and required target.
Assignments trim surrounding whitespace by default and use browser URL
parsing. A missing scheme receives HTTPS. The default policy permits HTTP
and HTTPS and checks for a dot in the hostname. The model can customize
these options for fields such as an internal preview or an archive.

The field stores nullable LONGTEXT and limits the canonical value to 2,000
UTF-16 code units by default. Unusable assignments become null. Model
validation rejects a missing required URL or a canonical value above the
write limit. The request rules check the raw submitted string, its length
and the standard HTTP(S) dotted-hostname policy. The raw input and canonical
URL can have different lengths.

Hydration preserves stored text, including older spellings. Application
defaults are literal values used on new records or SQL NULL. Field-aware
predicates canonicalize their operands without applying the write limit.
Use `whereNull` or `where_null` to find stored SQL NULL, even when a record
displays a fallback URL.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/url-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-url-fields.mjs)

## Store titles and long text

Use a bounded string for a Notes review title and long text for its body or
report. A string's VARCHAR width is independent of its application length
limit. The default width and limit are 255 when neither is supplied. Long
text uses LONGTEXT on MariaDB and has an optional application length limit.
The limit always counts UTF-16 code units.

Request rules validate submitted strings before trimming. Trusted model
assignments convert inputs to text, trim surrounding whitespace by default,
and turn empty strings into null. Model validation checks the converted
value before saving. Reads retain the original database text, including
whitespace and empty strings. Predicates apply input conversion without
enforcing the current write limit.

Literal text defaults keep their original spacing. New records and rows with
SQL NULL receive their configured application default. A literal VARCHAR
default also belongs to the schema. A factory, or either default form on a
long-text field, supplies application values only. An empty model value can
display its fallback while its database column is still NULL or empty text.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/text-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-text-fields.mjs)

## Store review contact emails

An email field stores application addresses in VARCHAR. It trims and lowercases
assignments and query operands by default. Configure either behavior on the
model. Storage width and the model length limit default to 255 independently.

The model applies a basic email syntax rule to the converted address. The
request rule checks the submitted string with the standard ASCII email
pattern and a 254-character ceiling. A required model field rejects an empty
value. An optional blank input becomes SQL NULL.

Reads preserve stored spelling, including imported addresses and surrounding
whitespace. Literal defaults also preserve their spelling in the application
and database. A factory supplies an application default. A lookup applies the
field's input conversion and compares through the database column's collation.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/email-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-email-fields.mjs)

## Generate ULID model keys

ULIDs use `CHAR(26)`. The application supplies a key when it creates a record
by default. Manual fields take an assigned identifier. A database-generated
field omits an empty value on insert and adopts the key from that MariaDB
statement. Declare the database default or trigger in a migration. A
duplicate-key failure leaves assignments available for retry.

Assignments and lookups trim and uppercase by default. Configure both when
you need exact matching for imported identifiers. Reads preserve stored case,
and record updates target that stored key. Request validation accepts either
ASCII case and checks the submitted text before model conversion.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/ulid-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-ulid-fields.mjs)

## Store UTC timestamps

Timestamp fields accept ISO dates, ISO instants and SQL datetimes. Offset-free
values use UTC, and explicit offsets resolve to the same instant across
editions. Invalid input becomes null. Required fields check presence after
conversion. Model values and JSON retain milliseconds. The SQL declaration
controls storage precision, and equality compares the supplied instant
against the stored value, including older DATETIME columns.

Literal defaults also define the SQL column default. Factories and literals
supply application defaults when creating records or reading SQL NULL. Use
an explicit null predicate to find those stored rows.

Automatic fields generate on insert, update or both. An update timestamp is
set even when the record has no other edits. Generated values become visible
after the write succeeds.

Notes initializes both timestamps when it saves or imports a new note. A patch
retains `createdAt` and sets `updatedAt`. MariaDB stores milliseconds, so create,
import, patch and read responses expose the same UTC values for each saved
state. The TypeScript starter widens both columns and preserves older rows,
including notes whose `updatedAt` was null.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/timestamp-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-timestamp-fields.mjs)
[Notes writes](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-request-validation.mjs) · [Notes imports](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-link-import.mjs)

## Validate record updates

A new record validates its fields and defaults. Saving an existing record
validates loaded values and explicit assignments. A field selected as SQL
NULL still participates in presence checks. Omitted columns stay outside
validation and writes. Automatic update timestamps follow their own save
policy.

A newer rule can reject an older row when its invalid value was loaded. Use
the field errors to repair that value before saving. A bulk patch validates
its supplied fields and can update an independent property without loading
the rest of the row. Failed validation leaves stored values intact and
keeps pending record edits available for correction.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/validation-fields-v1.json) · [MariaDB test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-validation-fields.mjs)

## Record relations and trash

### Link related records

An ordinary link persists and projects its target's primary ID. Loading that
reference leaves the ID projection in place. Explicit expansion fetches a
batch of referenced rows and projects the target's public fields. Repeated
identities share the batch result. A null reference or an unavailable target
expands to null. A trashed target keeps its persisted link until the database
foreign-key action runs on permanent deletion.

Assignment and lookup accept an ID or a record-shaped value with the target's
logical key, such as `{ reviewerKey: id }`. The target field converts the key.
The object supplies an ID for an explicit lookup. Set the link column separately
from the target key's physical column. Use a nullable link for `SET NULL`.
The case verifies that a key update cascades, a required reference restricts
deletion, and an optional reference clears when its target is deleted.
Cloud publishes each physical link and its target table.
[Relationship fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/link-fields-v1.json) · [MariaDB suite](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-link-fields.mjs)

### Trash and restore records

Opt in with a nullable timestamp marker. The default scope exposes live
rows. The two explicit scopes add trashed rows or select them alone.
Trashing a record updates the marker and automatic modification timestamps.
Restoring clears the marker. Pending edits stay in the record until the next
save. Bulk writes honor explicit owner predicates. Restore selects matching
trashed rows even from an ordinary live-row query. Permanent deletion uses
the requested visibility scope.

The three editions read the same fixtures and exercise actual MariaDB rows,
link projections and foreign-key constraints. Go also checks stale owner
predicates and that a batched relation stays on its original transaction.
[Versioned record lifecycle cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/record-lifecycle-v1.json)

### Page and filter records

The scoped Notes list accepts `from` and `before` as UTC calendar days.
The lower bound is inclusive and the upper bound is exclusive. Notes sort
by creation time descending, then by ID descending. Use a `limit` from 0
to 100 and a nonnegative `offset`. Requests with list options return
`notes` and the filtered `total`. The ordinary list returns its first 100
notes in the same order.

```http
GET /api/notes?from=2026-11-09&before=2026-11-11&limit=20&offset=20
```

Queries resolve logical fields, bind comparisons and distinguish SQL null
from an ordinary value. Count all matching rows or the non-null values of
one field. The count preserves the filters and ignores the page window.
[Notes paging fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-page-v1.json) ·
[Record query fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/record-lifecycle-v1.json)

### Patch matching records

A query patch validates trusted logical field assignments and prepares their
stored values before running one scoped update. It uses the query's
connection, deletion scope, order and limit. Automatic update timestamps
also apply to an empty patch. Unknown keys are ignored.

Use the old value in the predicate to let a single competing change win.
The Notes console exposes the same query in all editions.

```js
await Note.query().where({ owner, id, title: expected }).patch({ title: result })
```

The return value is the count reported by the driver. Set Go's
`clientFoundRows=true` to count matches whose values stayed the same.
The shared tests verify concurrent writers, validation, owner scope,
limited updates and rollback on the caller's connection.
[Notes fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-bulk-patch-v1.json) ·
[Lifecycle fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/record-lifecycle-v1.json)

## Plan and apply migrations

The shared case installs the first Notes table and saves a note. The next
release adds a nullable editor note. The original row keeps its title and
starts with a null annotation. A writer using the old columns can still add
another note. Reapplying the release adds no schema work. The authored down
operation removes the new column and retains both original records. The
same expansion can then run again.

All three editions check the older release's schema after expansion. The
native app managers also accept code-only releases with the same schema and
work declarations. Their cases restart an older runtime, preserve its queued
work and refuse mismatched declarations, incompatible queued work and
unverified expansion results. All three run their own migration manager
against real MariaDB with the same authored SQL and fixture values.
[Migration upgrade fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/migration-upgrade-v1.json)

Go's Notes launcher runs its service and application migrations under one
database lock. Its checks reject changed fingerprints, pending schema and
manual schema drift. Go acceptance also tests contract preflight, concurrent
installers, interrupted execution and checksum-bound repair.

## Generate migrations from models

Build a schema from each edition's field declarations. Review the expansion
of a title field, an indexed nullable note and a required field with a static
default. Apply the generated asset to an existing record. The old model can
still write a row, both titles remain intact and the database supplies the
same literal default. A new required field without a default blocks
generation before the database changes.
[Schema generation fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/schema-generation-v1.json)

Start with the current code-owned Notes model. Run `db:make-migration NAME`
to freeze the SQL and the schema it produces. TypeScript writes a Knex
migration and updates `server/database/schema.snapshot.json`. Go and Rust
write a JSON artifact containing both under `db3/model-migrations`.
Review the generated changes and commit the output. Source generation uses
an exclusive lock and runs in development. Repeating it with the same model
reports a no-op.

Run `db:migrate` in the release role and `db:check` to compare the compiled
model, committed history and live MariaDB. A release with pending migrations
fails the exact check. After a compatible expansion, the previous release
can continue reading and writing while the check reports a newer schema.
A narrowed or missing model column returns JSON with `matches` and
`compatible` both false. Go includes the failed shape requirement in
`diagnostic` and checks the original unnamed foreign keys.

Pass `--unique-indexes` after reviewing existing rows for a new unique
index. For removal, first generate and release `--retire` with the model
change. A later `--drop-retired` generation removes storage recorded by
that retirement. Applying both to an existing database in one run is refused.
Run `data.notes-model-migrations.v1` in `check-data.mjs` to exercise both
releases from source and fresh packages.
[Shared Notes release test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-model-migrations.mjs)

### Generate a feature app migration

Edit a feature's model, then run `apps:make-migration APP [NAME]` from the
Notes project in development. The command generates source without connecting
to MariaDB. TypeScript writes the migration and snapshot into the selected
app's `database/`. Go and Rust write the reviewed artifact under
`db3/app-migrations/<app-id>`. Models use tables prefixed by their owning feature.

Review the plan and commit its source. Upgrade the feature's manifest version
and run `apps:install APP` after draining its roles. It applies the feature's
own migration history. The host's `db:migrate` keeps the feature uninstalled.
The command accepts the same `--retire`, `--drop-retired` and `--unique-indexes`
options as host model generation.

Review Labels starts with a committed baseline. The shared fixture tests a
required column with a `blocked` receipt and no file. It generates a
nullable colour field and checks that
installing the new feature release preserves the original label. It also
checks the host's source and database before installation. Go and Rust can
embed the reviewed feature assets in a release and reinstall it against the
same ledger after the editable source directory has been removed.
Run `data.notes-feature-migrations.v1` in `check-data.mjs` to verify the
feature's generation and installation independently of the host's history.
[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/app-model-migration-v1.json) · [Notes verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-app-migrations.mjs)

## Configure a database connection

Set `DB_CONNECTION=mariadb` for Notes. Supply `DATABASE_URL`, or set
`DB_DATABASE` and the individual settings. The host defaults to `127.0.0.1`,
port to `3306`, user to `root` and password to empty. Provide the same
connection settings to web and worker processes.

`DB_POOL_MIN` defaults to zero and `DB_POOL_MAX` to ten. Set a whole-number
maximum of at least one and a minimum from zero to that maximum. Go opens the
initial connections at startup and uses `database/sql` for idle reuse. Each
physical session uses UTC for SQL expressions, even when the server or URL
specifies another timezone. When all connections are checked out, the next
checkout waits for a slot.
[Connection fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/database-connection-v1.json) ·
[Session check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-database-pool.mjs) ·
[MySQL driver settings](https://pkg.go.dev/github.com/go-sql-driver/mysql@v1.11.0)

The gate checks public connection settings and SQL sessions, then starts Notes
with the URL form and runs its migrations and a one-shot worker with the
individual settings. Run it against disposable loopback MariaDB.

```sh
node contracts/check-data.mjs ../go ../rust --case data.database-pool.v1
```

| Shared database capability | Verified engine |
| --- | --- |
| Model table installation, record queries, relations, soft deletion and transactions | MariaDB and MySQL |
| Native vector storage | MariaDB and MySQL with `VECTOR` support |
| Native cosine queries and vector indexes | MariaDB |
| Live model-schema inspection, generated migrations, and Notes release adoption | MariaDB |
| Dialect aliases, column types and pgvector text encoding | PostgreSQL dialect tests |

The shared engine runner uses a disposable `DB3_TEST_DATABASE_URL` on
`127.0.0.1` and runs the MariaDB cases. Pass `--mysql` with
`DB3_TEST_MYSQL_URL` for the MySQL cases, including a check that MariaDB
schema inspection refuses the MySQL catalog. The runner uses the existing
drivers and each edition's test framework.

```sh
node contracts/test-database-engines.mjs ../go ../rust
node contracts/test-database-engines.mjs ../go ../rust --mysql
```

## Store a native vector

Declare dimensions and explicitly select the vector or opt into ordinary
selection. Hidden vectors stay available to trusted code on selection.
Request rules check for arrays. Model writes check dimensions and finite
float32 values. Assign null or empty input to clear an optional vector.

A required MariaDB vector gets a cosine index by default. Give it a name or
disable it in the field definition. MariaDB binds JSON through `VEC_FromText`.
MySQL binds little-endian float32 bytes and omits the native index. PostgreSQL
coverage in the native editions covers dialect metadata and pgvector text.
[MySQL VECTOR type](https://dev.mysql.com/doc/refman/9.7/en/vector.html)

The shared test reads every writer's saved values and checks index names,
request rules, selection and clearing. Select both cases to check model
storage and Notes ranking against the same source and package revisions.
Supply `DB3_TEST_DATABASE_URL` for disposable MariaDB. To repeat the storage
case on MySQL, also supply a disposable TCP `DB3_TEST_MYSQL_URL`.

```sh
node contracts/check-compatibility.mjs . ../go ../rust \
	--case data.native-vector-storage.v1 --case ai.notes-generation.v1 \
	--report ../vector-compatibility
```

The standalone `--mysql` storage test accepts `DB3_TEST_MYSQL_SOCKET` for an
administrative login by socket.
[Dialect fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/vector-dialects-v2.json) · [Storage check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-vector-storage.mjs)

## Design tables from files

Store each version-one definition in `db3/tables/<name>.json`. The compiler
adds an implicit ULID `id` and binds each declared field to the edition's
record implementation. Text, long text, integers, decimals, booleans,
timestamps, choices, email, URLs, links and JSON keep their field-owned
storage and validation. Links name another table in the source set and
produce a foreign key with restricted deletion. Notes review topics and
reviews illustrate this workflow.

Names start with a lower-case letter and use lower-case letters, digits and
underscores. The prefix `db3_` is reserved. A design can declare labels, help,
and up to five row-label fields. Source help becomes schema comments.

The file revision is a SHA-256 digest of its exact bytes. A create supplies
no expected revision. Edits and removals supply the revision they read.
The stores write canonical tab-indented JSON and guard the whole set while
checking or updating links. A source update that would leave a dangling link
is rejected. Concurrent editors using the same revision get one successful
change and one conflict.

Review schema changes before applying migrations. A required field added to
an existing table needs a data migration. An optional field can be added
while earlier rows retain their values. Native Notes commands print the
snapshot and review plan with a database connection unavailable. Each
edition uses its own migration asset format.

For Go and Rust Notes, commit a reviewed `artifact` from the plan under
`db3/table-migrations/<id>.json` alongside the table definitions. The normal
migration command applies the artifact and publishes the models' Cloud field
settings. Web and worker roles require an installed schema. The release
tests keep a previous web process serving saved Notes through a compatible
expansion and check that missing or changed migration history blocks release.

Cloud's Databases view commits the portable table files and the edition's
migration to the environment branch. Select Go or Rust with `local.runtime`
in the version-one app profile. The matching offline planner accepts
`{ version: 1, id, previous, current, next }` on standard input. `previous` is
the last native snapshot or null, and `current` and `next` hold the complete
table definition arrays. It returns `{ version: 1, artifact }`, with a null
artifact for metadata-only changes. Cloud checks the Git head before committing
and applies the artifact through the app's normal migration role. Physical
changes also update `db3/table-migrations/head`, so Git can flag divergent
schema histories during publication.

[Shared source and row fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/table-design-v1.json) ·
[Native Notes planner test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-table-design-plans.mjs) ·
[Notes release test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-native-table-design-release.mjs) ·
[Cloud branch and native release test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-cloud-native-table-design.mjs)

Run `data.table-design-files.v1` and `data.notes-table-design-release.v1`
in `check-data.mjs`. The first checks invalid designs, canonical revisions,
concurrent edits and typed review rows. The second migrates linked reviews,
checks field settings, and verifies a separate retirement and cleanup release.

## Describe tables in Cloud

The migration command publishes model definitions to `db3_tables` inside
the app's MariaDB database. Each row contains the physical table name,
`owner: 'code'`, a JSON definition and an update time. The definition's
`fields` object uses physical column names. Column entries can have a label,
a type, an ordered list of choices, or a linked table. An empty field entry
lets Cloud infer its control. The optional `display` list keeps up to the
first five visible columns from the model's logical row-label declaration.
Password, encrypted JSON and vector fields are omitted from the definition.

An explicit migration run refreshes these rows even when the schema is
current. A registered model takes ownership of its table's settings. Cloud
shows code-owned settings as read-only and keeps the rows people created
for other tables.

The three editions use the same descriptor fixture for concrete and
app-defined fields. The Notes process case runs each migration command,
saves a note through its authenticated API and checks the Cloud Database
reader. Cloud links to the note by title, guards the model's settings
against edits, and retains an unrelated UI-owned definition after a repeat
migration.

[Descriptor fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/field-settings-v1.json) ·
[Notes and Cloud test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-field-settings.mjs)

## Inspect live database schema

`db:schema-inspect SNAPSHOT` reads the configured MariaDB catalog for the
base tables and named requirements in a reviewed snapshot. Use the shared
`{ "formatVersion": 1, "dialect": "mariadb", "tables": [...] }` format from
TypeScript's committed model snapshot. The native migration planners have
their own snapshot formats.
Application code can call `Database.inspectSchema` in TypeScript,
`migrations.InspectSchema` in Go, or `migrations::inspect_schema` in Rust.

The JSON report contains `schemaMatches`, `compatible`, and `observed`. The
observed snapshot lists the requested objects present in the database, ordered
by name. Index members keep their physical order. Checks include column
types, primary status, nullability, single-column uniqueness, static defaults,
JSON validity, named full-column indexes and named same-database single-column
foreign keys. Index directions and referential actions are checked when stated
in the model. A full-column MariaDB hash index can satisfy a unique requirement
without a declared sort direction. Extra objects are outside the projection. An extra unique index
on one modeled column can still change that column's reported uniqueness.
Comments come from the reviewed snapshot.
[MariaDB column metadata](https://mariadb.com/docs/server/reference/system-tables/information-schema/information-schema-tables/information-schema-columns-table) ·
[MariaDB index metadata](https://mariadb.com/docs/server/reference/system-tables/information-schema/information-schema-tables/information-schema-statistics-table.md) ·
[Long unique indexes in MariaDB](https://mariadb.com/docs/server/mariadb-quickstart-guides/mariadb-indexes-guide)

An exact match exits 0. Drift returns the report and exits 1. Live nullable
columns formerly modeled as required can leave `compatible` true. Run the
edition's migration or release checks for migration history and installation
state. Inspect a stable catalog after the migration finishes. The inspector
checks the connected engine before reporting compatibility. Its catalog
queries leave application rows and schema untouched.

Run `data.live-schema-inspection.v1` in `check-data.mjs` to compare the
reports and the unchanged catalog and sample rows for all eleven scenarios.
[Shared snapshot and cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/schema-inspection-v1.json) ·
[Notes test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-schema-inspection.mjs)

## Adopt an existing schema

Run `db:migrate --baseline-if-matching` with the reviewed release before
starting runtime roles. An untracked owner whose live schema matches the
reviewed end state records its migration identities without running their SQL.
The catalog check covers declared columns, defaults, indexes and foreign keys.
An empty owned schema runs the ordinary migrations. An existing ledger
continues with its ordinary pending work. A partial or mismatched owned schema
refuses adoption before writing that owner's history.

The JSON receipt has `applied` and `baselined` arrays containing the
edition's migration names. Adoption receipts and rollback fences commit
together. Later authored migrations keep their ordinary reversal rules.

The Notes case imports the installed schema without its ledger, refuses drift,
and checks that competing commands record a single baseline. The saved note
and its session survive process replacement.
[Shared Notes adoption test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-migration-baseline.mjs)

## Monitor database queries

Query monitoring records completed operations. The events include a source,
SQL template, elapsed milliseconds and result. Use a framework category to
associate related queries with an operation. The Notes request paths use
`notes` for their application queries.

Use `PLATFORM_QUERY_MONITOR=slow` to retain and deliver slow queries.
`PLATFORM_QUERY_MONITOR_SLOW_MS` supplies the threshold in milliseconds,
and `PLATFORM_QUERY_MONITOR_MAX` bounds the recent buffer. Use
`PLATFORM_QUERY_MONITOR_SOURCE` to distinguish process roles. Interactive
development enables monitoring by default. Set `off` to disable it or
`full` to include diagnostic bindings. Set
`PLATFORM_QUERY_MONITOR_BINDINGS=false` to omit values in any mode.

Devtools receives JSON `{ "events": [...] }` asynchronously at the URL
configured by `PLATFORM_DEVTOOLS_EVENTS_URL`. Delivery is bounded and a
failed batch only affects diagnostics. Use local subscribers to inspect the
most recent events without requiring the HTTP receiver.

The shared Notes test uses real MariaDB and an owned loopback event receiver.
It verifies slow successes, slow failures, operation attribution, and the
binding opt-in through authenticated Notes writes.
[Shared Notes query monitor test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-query-monitor.mjs)

## Project joined rows

Reuse field codecs in read-only SQL results. The query owns authorization
and aliases. Field definitions name the output and control hydration,
defaults, private values and JSON formatting. A missing or SQL NULL value
uses the declared fallback when present. Hydration never generates a new ID.

Notes serves `GET /api/notes/:id/overview` as
`{ overview: { id, title, createdAt, attachmentId, attachmentName } }`.
It picks the highest-id ready attachment in the note's private library.
Empty joins use null for both attachment fields. An absent or unowned note
returns 404 to a signed-in requester.

[Portable projection cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/projections-v1.json) ·
[Shared Notes overview test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-projections.mjs)

## Explore the app in the console

Open the edition's `repl` command from the project directory. The terminal
keeps JavaScript variables between prompts and accepts top-level `await`.
`app().db.migrations.check()` can inspect an empty database. Migrate the
development database before using models.

```js
app().directory
const notes = await Note.query().orderBy('title').limit(5).all()
const { matches, compatible } = await app().db.migrations.check()
```

`models.Note` and `Note` use the same registered model. `Note.create(fields)`
prepares a record. `await note.save()` validates and persists it. Use
`.clear` to restore the initial bindings, and `.exit` or Ctrl+D to close
the terminal and its database session.

Go and Rust use Node.js for JavaScript evaluation in this development command.
The native process owns the database, field validation and writes. An app
can register extra functions for `app().call(name, data)`, such as
`await app().call('apps:list')` in native Notes. Schema check details beyond
`matches` and `compatible` follow each edition's migration service.
[Shared console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-script-console.mjs)

## Serialize durable work

The version 1 envelope has four keys, `format`, `version`, `name` and
`state`. The format is `platform.serialized-object`. Every process
registers the same root and model names. Declaration names trim surrounding
ECMAScript whitespace. They contain 1–200 ASCII letters, digits or characters
from `@._:/-`. Duplicate name and type pairs are idempotent. Conflicting pairs
fail. Stored envelopes and model references resolve the exact registered names.
A record contributes only
`{"$platform":"active-record","model":"notes.note","id":"NOTE_ID"}`.
Validation visits array-index names numerically before other object
properties, for both constructor objects and saved state. Remaining saved
properties follow document order. Repeated property names keep the first position
and last value. Errors identify the first invalid field with a path of at
most 500 UTF-16 code units.
[ECMAScript property order](https://tc39.es/ecma262/#sec-ordinaryownpropertykeys)

Binary64 state rounds `9007199254740993` to `9007199254740992`. Use decimal
strings for exact large integers. Numeric model IDs require safe integers.
A saved number such as `1e400` fails validation at its field path.
The state depth budget starts at `$.state` at depth zero. A record marker at
depth 63 remains valid, including its scalar identity fields. Excessive
nesting reports the first path that reaches depth 64.

The serializer validates all state before looking up current rows. It admits
up to eight distinct lookups at once on a pool. Repeated references share one
load for the same registered model and typed key. The constructor runs only
after every lookup succeeds. Missing rows and unavailable providers have
separate error codes. Go reads serially on a dedicated connection or a
transaction to preserve its scope.

Notes adds the envelope to the Redis preview job as `request`. The worker
checks the restored note against the queued owner and note ID. Older
jobs with scalar owner and note IDs still run. The shared case edits the note
before the worker starts and checks failed previews for deleted rows and
invalid state. Previews with numeric overflow or excessive nesting settle as
failed jobs, including when the nesting exceeds the Redis decoder's limit.
The worker processes the next valid job. Notes scopes receipts to the owner
and keeps private field paths in the serializer. A disposable MariaDB view
checks bounded concurrency and deduplication.
[Shared wire cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-v1.json) ·
[Diagnostic cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-diagnostics-v1.json) ·
[Number cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-numbers-v1.json) ·
[Overflow cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-overflow-v1.json) ·
[Depth cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-depth-v1.json) ·
[Lookup cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/serialization-lookups-v1.json) ·
[Wire conformance case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-serialization-wire.mjs) ·
[Notes preview process case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-serialized-preview.mjs)

## Application events

Register listeners by exact event type and remove them during shutdown.
Dispatch awaits the captured registrations in order and stops at the first
returned failure. Registration changes apply to subsequent dispatches. A
one-shot listener is admitted at most once across nested and overlapping
dispatches, including when both have captured its registration. Use the
queue service when work must survive process replacement.

Notes emits `NoteCreated` after commit. The web role's listener invalidates
only the owning account's authorized WebSocket views. The shared Notes
fixture checks that the owner can read the committed note as soon as the
invalidation arrives.

[Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#publish-a-committed-application-event) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#publish-a-committed-application-event) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#publish-a-committed-application-event)

## Notes realtime

Register or sign in, then open `/ws/notes` on the Notes application's HTTP
listener. The browser supplies the existing HttpOnly cookie and its exact
Origin. Send `{"type":"authenticate"}` and wait for `{"type":"ready"}`.

Subscribe with a `message` frame containing
`{"type":"channel.subscribe","channel":"notes:OWNER_ID"}` in `data`.
Get the owner ID from `GET /api/me`. Subscribe to `note:NOTE_ID` to watch one
owned record. The server sends `channel.subscribed` or `channel.denied` inside
a `message` frame. Use `channel.unsubscribe` to remove one subscription.

Changes through the normal Notes API publish `channel.event` with event
`changed` and data containing `noteId` and `operation`. The owner channel
reports `created`, `updated` and `deleted`. The resource channel rechecks
the saved record and sends `channel.denied` on deletion. A revoked session
closes with `4401` before the next delivery. After a reconnect, subscribe
again and read the HTTP snapshot after acknowledgement. Events sent
while disconnected have no replay history.

### Connect a browser client

Notes serves `WebSocketClient` as a standalone ES module at
`/notes/websocket-client.mjs`. The rooms page imports it on the same origin.

```js
import { WebSocketClient } from '/notes/websocket-client.mjs';

const url = new URL('/ws/notes', window.location.href);
url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
const client = new WebSocketClient({ url: url.href, auth: 'cookie', onSubscribed: reloadNotes });
const dispose = client.channel(`notes:${ownerId}`).on('changed', reloadNotes);
client.connect();
```

Supply the signed-in account's ID and a function that reloads its authorized
HTTP snapshot. Each registration owns its listener. Call `dispose()` when
leaving the feature and `client.close()` on logout or application disposal.
Close and connect again when changing credentials. A disconnected command
returns `false`. The client waits for each subscription acknowledgement
or denial before sending the next, including after automatic reconnect.

The TypeScript package owns the browser source. From the TypeScript checkout run
`node contracts/sync-notes-rooms.mjs ../go ../rust` to refresh the packaged
native modules and room assets. The edition check compares the generated
bytes. Both native hosts embed the module in their executable and serve
it through their normal Notes asset routes.

The Notes runner verifies paced subscriptions, renewed authorization and
private updates through real sockets. Its `--browser` mode also checks
that the rooms page loads the module and uses it for chat, drawing and
studio admission.
[Shared Notes realtime test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs)

### Bound WebSocket resources

These settings apply to each web process. Notes reads the camel-case names
from the JSON object in `DB3_NOTES_WEBSOCKET_LIMITS`. Durations use milliseconds.
The framework counts a connection before authentication and returns HTTP
403 when its admission allowance is occupied. Public sockets count against
the total, the public allowance and the allowance for the direct network peer.

| Notes setting | Framework default |
| --- | --- |
| `maxConnections` | 1,000 concurrent upgrades and sockets |
| `maxPublicConnections` | One quarter of the total rounded down, with a minimum of one. Notes requests 64 when using the default connection total |
| `maxPublicConnectionsPerSource` | The lower of 16 or the public allowance |
| `maxPayloadBytes` | 64 KiB per incoming or outgoing frame |
| `maxBufferedBytes` | 256 KiB of outbound text per connection |
| `maxPendingMessages` | 16 active and queued incoming actions per connection |
| `maxPendingSends` | 32 pending send authorization checks per connection |
| `authTimeoutMs` | 5,000 ms |
| `heartbeatMs` | 30,000 ms |
| `shutdownTimeoutMs` | 3,000 ms |

Incoming actions run in order. The active action counts against its limit.
The server closes with `1008` when another action would exceed the limit.
The connection closes with `1009` for a frame over the payload limit or an
outbound frame over the remaining buffer budget. The buffer budget can be
smaller than the per-frame limit.
Too many pending send checks close with `1013`. At shutdown the service
withdraws admission, cancels actions, sends `1001` and bounds transport cleanup.

[Notes conformance case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#bound-websocket-resources) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#bound-websocket-resources) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#bound-websocket-resources)

### Watch local session presence

Open `/ws/notes/session` with the same cookie and authentication frame. After
`ready`, the server sends a `message` with `data` shaped as
`{"type":"presence","users":[{"userId":"OWNER_ID","connections":1}]}`.
The list contains only the viewer's own entry. Each ready authenticated tab
counts separately on this exact endpoint in the current process. Query strings
share the count. Close a tab to see the count fall in another tab. Presence
reflects connection liveness and can lag when the network drops.

The server joins each authenticated session to its account group. Browser
subscription commands cannot join or leave that group. Committed writes send
`{"type":"notes.changed","data":{"noteId":"NOTE_ID","operation":"created"}}`
to the owner's tabs. Every delivery checks the recipient's current session.
Reconnect and reload Notes over HTTP to recover the current state.

Set `DB3_TEST_DATABASE_URL` to a disposable loopback MariaDB login that can
create and remove temporary schemas. The runner starts all three normal
launchers with external providers disabled or simulated.

```sh
node contracts/test-notes-realtime.mjs ../go ../rust
```

[Two-account Notes fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-realtime-v1.json)

### Collaborate in a room

Open `/notes/rooms.html` on a running Notes app. Select a room, send a
message and draw a stroke. Open the same room in a second tab to see
the live updates and reload the page to restore saved history.

| Room | Socket | Access |
| --- | --- | --- |
| Public lobby | `/ws/rooms/lobby` | Send `{"type":"connect"}`. All lobby profiles have `userId: null`, including signed-in visitors. |
| Signed-in members | `/ws/rooms/members` | Send `{"type":"authenticate"}` with the browser session cookie on the upgrade. |
| Gated studio | `/ws/rooms/studio` | Use session authentication and an account grant. The same-origin `POST /api/rooms/studio/join` accepts `{"code":"..."}` and returns `{"ok":true}`. Set `DEMO_ROOM_CODE` to configure the shared studio code. |

All upgrades require the configured origin. The lobby allows 64 pending
or active connections, with at most 16 per transport peer. The native
grant handlers allow 10 attempts per peer per minute. Session and grant
checks run again before private actions and delivery.

Send commands as `{"type":"message","data":{...}}`. The accepted data shapes are
`{type:"profile",name,color}`, `{type:"cursor",point}`, `{type:"chat",text}`
and `{type:"stroke",color,points}`. Colors are six-digit RGB hex strings.
A point has `x` and `y` in `[0,1]`. A cursor can be cleared with `null`.
Strokes take 2 to 200 points. Profile names and messages are trimmed and
bounded to 32 and 500 UTF-16 units respectively. The server attributes
signed-in names and generates chat and stroke IDs. An invalid payload
closes the socket with `1008`.

After `ready`, the server sends `history-start`, the saved `chat` and
`stroke` messages and `history-end`. It then joins the connection to the
live room and sends a `presence` snapshot. Live messages update one room,
including `presence-upsert`, `presence-remove` and `cursor`.
The MariaDB record retains the latest 50 messages and up to 500 strokes.
Chat and stroke broadcasts follow the database commit. Cursor position
and tab presence live in the serving web process.

```sh
node contracts/test-notes-realtime.mjs ../go ../rust --browser
```

Use disposable MariaDB as above. The fixture exercises admission, room
isolation, server attribution, departure and history after process replacement.
The optional Chromium check sends chat, draws a stroke and joins the studio
through the bundled Notes page. [Versioned room fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-rooms-v1.json)

### Push results from a separate worker

Configure the Notes Redis queue, give both roles the same dedicated
`DB3_NOTES_REALTIME_TOKEN` and set the web role's `DB3_NOTES_QUEUE_WORKERS`
to `0`. Set `DB3_NOTES_REALTIME_URL` on the worker to the web process's
private HTTP(S) URL ending in `/_internal/realtime/publish`. Keep that path
on a private network. Supply the token as a service bearer credential.

The receiver accepts `POST` with JSON `{channel, event, data}` up to 64 KiB.
It returns `401` for missing or invalid service credentials and for requests
with a browser Origin. It returns `400` for an invalid publication, `413`
for an oversized body, and an empty `204` for acceptance. Each browser send
rechecks the session and the note's current ownership.

Subscribe to `note:NOTE_ID` and submit a queued preview. The worker sends
`preview.ready` with `{"previewId":"1"}` after the current lease stores the
receipt. Read that receipt through the authorized HTTP endpoint. Relay failure
or a disconnected browser can lose the signal. The saved receipt remains
available until expiry. The URL selects one API process.

Set `DB3_TEST_REDIS_URL` to a disposable loopback Redis or Valkey instance and
add `--redis` to the Notes realtime command above to exercise both roles.
On `SIGTERM`, the dedicated worker stops claiming previews and waits for
admitted jobs and their publication attempts. A replacement continues queued
previews in the same Redis namespace. Run `realtime.redis-preview-drain.v1`
through the Realtime gate to check the handoff with two occupied slots.

### Replay a Redis queue failure

Run `queue:retry FAILED_JOB_ID` with `QUEUE_DRIVER=redis`, the preview worker's
Redis URL in `QUEUE_REDIS_URL` and its prefix in `QUEUE_REDIS_PREFIX`. Use the
retained failed delivery ID. Each accepted replay returns a fresh delivery ID.
The saved job data, backoff, origin and remaining chain carry forward. Workers
see a fresh attempt budget and `payload.retryOf` links to the immediate
failure's delivery ID and job UUID. An old retry deadline clears, and a caller
can set a fresh window with the Redis API. Use `--queue`, `--delay` and `--tries`
to override delivery policy at the console.

The Redis suite replays a TypeScript failure in Go and processes the
replacement in TypeScript. It also replays a Rust failure in TypeScript and
Rust, then processes those replacements in Rust and Go. The Notes process
test injects one failed attempt for a preview submitted through the HTTP API.
It replays from the console, checks the original retains its failed status and
receives the replacement preview from the real worker on the owner's channel.

[Shared Redis fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/redis-queue-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#replay-a-redis-queue-failure) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#replay-a-redis-queue-failure) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#replay-a-redis-queue-failure)

### Run a queue worker from the console

Use `queue:work` or its `queue` alias with the Redis preview namespace. Select
a queue by position or `--queue`, use `--queues` for an ordered list, or use a
quoted `*` to discover queues. Exclusions are exact. An explicit selection
takes precedence over the process profile in `DB3_QUEUES`. A present empty
profile refuses the invocation unless the command supplies a selection.

`--once` finishes at most one eligible delivery and exits when the queue is
idle. Delayed and excluded jobs remain available to other invocations. Named
`--pool` values own their queue selection and capacity. Run several named
pools by separating their names with commas, without other selection flags.
Long-running Redis workers wait for work or stored deadlines and drain
admitted attempts when signalled.

The shared Notes case selects the next eligible preview after a delayed and
an excluded queue. It verifies a second eligible job remains pending, tests
an empty wildcard check through the alias, and runs the `previews` and
`preview-repair` pools together. Both results are retained and announced on
the owner's channel. Each edition also refuses conflicting selection before
opening the worker runtime.

[Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#run-a-queue-worker-from-the-console) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#run-a-queue-worker-from-the-console) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#run-a-queue-worker-from-the-console)

### Run a MariaDB worker from the console

Run the same `queue:work` command and selection options with
`QUEUE_DRIVER=database`. Workers use the enabled runtime and its installed
job versions. A one-shot worker claims one available delivery, and leaves
future deliveries, unselected queues and other ready jobs waiting. The
workspace summary preserves its scheduler claim hook and the next hourly
occurrence. Application errors recorded as job outcomes remain available to
operators through the queue's failure receipts.

The shared Notes test checks delayed and excluded lanes, one-shot exit, multiple
named pools and a post-start delivery. It checks committed state and terminal
output. The native cases restart the private relay, recover an accepted job and
deliver a delayed one through stored deadlines. The Rust relay also checks
origin and credential restrictions.

[Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#run-a-mariadb-worker-from-the-console) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#run-a-mariadb-worker-from-the-console) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#run-a-mariadb-worker-from-the-console)

### Recover from a database outage

Continuous MariaDB workers retry from stored deliveries after a connection
failure. A reconnect creates no new delivery. An interrupted attempt with an
uncertain outcome is recovered through its stored lease. Rust's catch-up scheduler
resumes from its stored checkpoint. A one-shot operation returns its error to
the caller.

Run the scheduler fixture with `--database-outage` on a disposable MariaDB.
Each combined Notes process completes one job, returns HTTP 503 during the
interruption, then completes the delayed job and returns HTTP 200. Both jobs
have one recorded claim.
[Recovery fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/queue-connection-recovery-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs)

### Configure a worker pool

An application can run HTTP, scheduled dispatch and workers in one process.
The same app can launch dedicated roles against the shared queue. Each pool
slot owns one active delivery. TypeScript handlers, Go goroutines and Rust
async tasks can all wait on I/O concurrently without requiring a process per
slot. Queue leases, retry rules and scheduled occurrence identity apply in
both layouts.

For a small sandbox, measure the combined process at the intended slot
count. Each active job still uses memory. Separate workers let you scale
queue capacity independently and place CPU-heavy jobs in their own process.

Configure queue admission, concurrency, a batch size, an interval and startup
staggering in each worker. The interval is expressed in milliseconds in the console.
`--interval` overrides `QUEUE_WORKER_INTERVAL_MS`, which overrides the pool
interval. The default is 1000 ms and whole-number values from 1 to 99 ms use 100 ms.
A staggered pool gives each slot a randomized first admission time within one
interval. `--once` checks one delivery immediately, including in a staggered pool.
The native Notes one-shot workers can settle local deliveries with a web
role's relay token and an empty relay URL.

Use `--max-jobs` to set the sequential batch size of each execution slot.
It overrides `QUEUE_WORKER_MAX_JOBS_PER_TICK`, and the default is five.
Each handled attempt counts toward the batch. A full batch returns the slot
to the backend's wait path. A single-slot MariaDB worker waits for its interval
before claiming the next batch. In a pool, a successful claim can wake one
waiting sibling early. Redis can start the next batch as soon as the selected
queues report ready work. The pool's concurrency still determines how many jobs
can run at the same time. `--once` runs at most one delivery.

Set the label with `--name`, then `QUEUE_WORKER_NAME`, with `queue-worker`
as the default. Continuous workers print the label at startup. TypeScript uses
it for the process title. `QUEUE_WORKER_VERBOSE=yes` enables delivery
diagnostics from the environment.

Each continuous MariaDB pool publishes one durable observation. Install the
worker schema before startup. The record includes the invocation ID, worker
label, host and PID, queue selection and exclusions, configured capacity,
active delivery references, phase, terminal outcome counts and timestamps.
TypeScript reports the busy count and a representative current delivery. Go
and Rust report the active references for the whole pool. The observation view
marks a worker offline after the configured heartbeat age and preserves the
stopped phase after graceful shutdown. An operator can use 90 seconds as the
staleness threshold. Native readers return up to 500 observations from the
last day.

A replacement can claim eligible work while the original pool is `stopping`.

Authorize inspection before showing process details. Use the independently
authorized job lookup for delivery details. The worker observations contain
only operational metadata and never grant authority over a lease.

MariaDB workers use the interval in their existing wait path. TypeScript uses
it for idle SQL checks. Go waits for committed hints and stored deadlines.
Rust also has a push-only mode for producers that signal commits. Its default
keeps the interval as a fallback for clients that send no signal. Both native
workers apply the interval when ready work needs another claim check in
push-only operation. Redis continues to wake through its stream. The shared
Notes fixtures check pool capacity, one-shot admission, naming and shutdown.
They check the flag override with database claim timestamps and the environment
setting with committed previews across Redis batch boundaries.

[MariaDB process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs) · [Shutdown and retention test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-job-run-retention.mjs) · [Redis process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-realtime.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#configure-a-worker-pool) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#configure-a-worker-pool) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#configure-a-worker-pool)

### Run combined or separate roles

Notes can serve HTTP and run named MariaDB worker pools in one process. The
combined host keeps the next calendar occurrences queued. A web-only host
and a dedicated worker can use the same database and installed jobs.

`scheduler:keep` reconciles schedules once in an independent process. It
queues durable occurrences and exits. Competing invocations preserve the
same delivery for an admitted occurrence. Workers execute the deliveries
and maintain recurrence when they claim a scheduled job.

The process fixture checks HTTP while two deliveries occupy the combined
process's slots. On shutdown, the listener closes and both admitted jobs
drain. Dedicated web, scheduler and worker commands reuse the saved state.

[Process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-job-run-retention.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#run-combined-or-separate-roles) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#run-combined-or-separate-roles) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#run-combined-or-separate-roles)

### Connect a machine client

On the Notes web process, set `DB3_NOTES_MACHINE_GRANT_FILE` to a private JSON
grant with `id`, `ownerId`, `tokenHash` and `enabled`. Use a stable machine ID,
the account's ULID, the lowercase SHA-256 digest of a random service bearer,
and a boolean access switch. Give the bearer to the machine separately. Replace
the grant atomically to change its scope or rotate the bearer. The server reads
the current grant on each authentication check.

Connect to `/ws/notes/machine`. A service may omit Origin. A supplied Origin
must match the app's allowed origin. Send `{"type":"authenticate","token":"BEARER"}`
and wait for `ready` and an application message with `type: "machine.ready"`
and the verified `principalId`. Send a `message` frame with data
`{"type":"notes.count","ownerId":"OWNER_ULID"}`. The response carries the
authorized count, or `{"type":"notes.denied"}` if the requested owner differs
from the grant. This endpoint takes machine commands and keeps browser named
subscriptions on `/ws/notes`.

The same stable principal is rechecked on actions, sends and heartbeats.
Missing, revoked or reassigned credentials close with `4401`. A suspended grant
closes with `4403`. Invalid commands close with `1008`. The standard Notes
realtime gate exercises this contract using disposable grants and two accounts.

### Read and update the inbox

Sign in to use the account inbox. Add `?noteId=NOTE_ULID` to browse or
update the inbox for a note you currently own. Send the exact app Origin
on writes. Notes derives the recipient from the authenticated session and
checks current note access on every operation.

| Request | Result |
| --- | --- |
| `GET /api/inbox` | A page of `items`, the scope's `unreadCount`, and `nextBefore`. |
| `POST /api/inbox/demo` with `{ "presentation": "banner", "noteId": "NOTE_ULID" }` | A fixed notice to the signed-in owner with subject `note:NOTE_ULID` and context `{ "app": "notes" }`. The first acceptance returns `201`. A repeat for that note and presentation returns `200` with the same receipt ID. Omit `noteId` for a new account notice. |
| `POST /api/inbox/{id}` with `{ "transition": "read" }` | `{ "ok": true }`. Also accepts `unread`, `dismiss` or `archive`. Use the item's scope. |
| `POST /api/inbox/read` with `{}` or `{ "subject": "note:NOTE_ULID" }` | `{ "read": count }` for every changed row in the chosen scope or matching subject. |

Choose `view=inbox` (the default), `banners` or `unread`. Set `limit`
from 1 to 100 and pass `nextBefore` as `before` to page backwards. The total
counts all unread, unarchived items in the scope. Dismissal hides a banner
while its read and archive timestamps stay independent. Archive removes an
item from active views. The public item includes message content, subject
and ISO 8601 UTC timestamps.

Connect to the private `/ws/inbox` endpoint using the session cookie.
The server selects the recipient group. Fetch the inbox when the socket
becomes ready, after `inbox.changed`, and on reconnection. The event signals
a committed change and carries no message body. The shared realtime fixture
checks recipient isolation, duplicate acceptance, scope permissions and
the saved state after restart.
[Inbox scenario](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/verify-notes-inbox.mjs)

### Deliver while a notice is unread

Set `DB3_NOTES_NOTIFICATION_OUTBOX` to a private directory, migrate Notes
and run it on loopback. The sample mail provider writes previews to that
directory. Sign in and save a note before trying the notification endpoints.

| Request | Result |
| --- | --- |
| `GET /api/notifications` | Your preference and the latest 100 Notes delivery records. Each record gives its channel, status, inbox item ID and provider reference when present. |
| `PUT /api/notifications/preference` with `{ "level": "important" }` | Your saved preference. Choices are `everything`, `important` and `inApp`. |
| `POST /api/notifications/demo` with `{ "noteId": "NOTE_ULID", "important": true }` | `202` with an inbox receipt and `channels.mail: "held"` when your preference permits mail. Use your own note and send the exact app Origin on writes. |

The sample uses one business key and subject per note. Repeated submissions
return the same item and keep one history row per channel. A worker claims the
mail row while its inbox item is unread and unarchived. An earlier read or
archive records `skipped`. Provider acceptance records `sent` and its provider
reference. The folder holds preview messages, and the demo history retains
status and references with content retention disabled.

The shared test starts a producer, submits notices as two accounts, marks
one subject read and archives another. It replaces the producer, runs each
edition's ordinary worker entry point, and checks the inbox, history and
outbox after restarting web. It checks the important-only and inbox-only
preferences, repeat suppression and foreign note refusal.

In the combined role, `SIGTERM` closes the HTTP listener and stops new
queue claims. A claimed send can finish and store its provider receipt
before the process closes. A waiting delivery keeps its original attempt
count and can run in a replacement worker. The shutdown case holds a
loopback provider response while checking listener closure and verifies
both private receipts after replacement.

```sh
node contracts/test-notes-notifications.mjs ../go ../rust
node contracts/test-notes-notifications.mjs ../go ../rust --combined-shutdown
```

Use `DB3_TEST_DATABASE_URL` for the disposable MariaDB login.
[Notes notification fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs)

### Send a Web Push notification

Derive the application signing identity from `APP_KEY` using
`push.vapid`. Use the same key across web and background roles so
changing runtime preserves the browser's public signing key.
Serve the browser enrolment flow over a secure origin and store the
subscription under the authenticated account. A subscription endpoint
belongs to one account at a time. Device lists expose the ID, label,
creation time and last accepted delivery time.

In Notes, enable `DB3_NOTES_WEB_PUSH=1` and run the edition's migration
command. Sign in, save a note and open **Device notifications** to enrol
your current browser. Choose a saved note and send a review notice. If
the inbox item remains unread and preferences allow push, the worker sends
the notification. Read or archive the item before the worker claims it to
record a skipped push instead.

| Request | Result |
| --- | --- |
| `GET /api/push/devices` | The app's `publicKey` and the signed-in account's `devices`. |
| `POST /api/push/devices` with `subscription` and optional `label` | `201` with the saved `device`. The browser may send `expirationTime` with its endpoint and keys. |
| `DELETE /api/push/devices` with `endpoint` | `200` with `removed` for the current account. |
| `POST /api/notifications/demo` with an owned `noteId` | `202` with an inbox receipt and `channels.push: "held"` when push is eligible. |

All device requests require a Notes session. Writes require the exact app
origin. Configure `DB3_NOTES_PUSH_SUBJECT` for a separate VAPID contact
and `DB3_NOTES_PUSH_HOSTS` for an app-owned provider allowlist. Go and Rust
accept a private root through `DB3_NOTES_PUSH_CA_FILE`. TypeScript uses
Node's `NODE_EXTRA_CA_CERTS` setting.
[Node certificate configuration](https://nodejs.org/api/cli.html#node_extra_ca_certsfile)

Send a title, body and optional app link and tag. The service sends a fresh
encrypted record to each device. The signed request names the provider
origin and the app contact. TTL defaults to one day and stays between zero
and 28 days. A provider response of 404 or 410 removes the expired device.
The provider destination must match the configured HTTPS host policy
and redirects are refused. The result counts provider acceptances.
[Web Push encryption](https://www.rfc-editor.org/rfc/rfc8291) ·
[VAPID application keys](https://www.rfc-editor.org/rfc/rfc8292)

The shared cryptographic case checks the signing key, JWT claims and a
browser-decryptable record. The native delivery gate uses disposable
MariaDB and an isolated HTTPS provider. It verifies account transfer,
expiry, redirect refusal and persistent device metadata.
Set `DB3_TEST_DSN` and `DB3_TEST_DATABASE_URL` to the disposable server.

```sh
node contracts/test-web-push.mjs ../go ../rust
```

[Versioned Web Push fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/web-push-v1.json)

Run the Notes process case with disposable `DB3_TEST_DATABASE_URL`. Add
`--browser` to exercise the shared settings page and real service-worker
registration in an isolated Chromium profile. The browser permission
prompt, its external subscription service and the delivery provider use
synthetic fixtures.
The asset gate compares the settings page, bundled browser client and
root service worker that each edition serves.

```sh
node contracts/test-notes-push.mjs ../go ../rust --browser
```

### Send an Intercom notification

An operator can send a named event or direct Messenger message to one saved
Notes account. Supply a JSON request on stdin and configure
`INTERCOM_ACCESS_TOKEN` on the server. A direct message also needs
`INTERCOM_ADMIN_ID`. Notes checks the account before delivery and confines
action links to the configured application origin.

```json
{
	"mode": "event",
	"userId": "01J00000000000000000000001",
	"eventName": "note_review_ready",
	"metadata": { "review_count": 2, "title": "October notes" }
}
```

Replace `userId` with the saved account's ID. Event names start with a
lower-case letter and use up to 100 lower-case letters, digits, underscores
or hyphens. Event data accepts up to 20 fields. Keys contain 1 to 100 ASCII
letters, digits, underscores or hyphens. Values contain up to 255 UTF-16
code units of text or a finite number.

For a direct message, send the message content and an optional action.

```json
{
	"mode": "message",
	"userId": "01J00000000000000000000001",
	"message": {
		"title": "Review ready",
		"body": "Open your note.",
		"action": { "label": "Open Notes", "href": "https://notes.example.test/notes" }
	}
}
```

The adapter searches `external_id` for the application account's ID. If it
finds zero matches, it creates a user contact. A creation conflict permits one
new lookup. Multiple matches and non-user contacts fail before submission.
An event uses the application ID and a UTC Unix timestamp in seconds. A
direct message uses the returned contact ID, sends `message_type: "inapp"`
and sets `create_conversation_without_contact_reply` to `false`. It accepts
plain title, body and action text, escapes them for HTML and replaces body line
breaks with `<br>`. Action links require absolute HTTP or HTTPS URLs without
URL credentials.

Requests use the fixed HTTPS API with version `2.14` and refuse redirects.
The same deadline covers contact resolution and submission. It defaults to
ten seconds and Notes accepts `INTERCOM_TIMEOUT_MS` from 1 to 30000. The
operator receives `status: "accepted"` and the mode, with `id` for an accepted
direct message. Intercom manages subsequent message display. The caller owns
retry policy. HTTP refusals expose the operation and status.
[Notes Intercom fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-intercom.mjs)

### Configure a mail transport

The framework reads `MAIL_TRANSPORT` first and uses `MAIL_MAILER` when the
first setting is empty or absent. Names are case-insensitive. An empty or
unrecognized selection writes local previews to `MAIL_FILE_DIRECTORY`
or `storage/mail`. `MAIL_FROM` overrides the app's sender fallback.

Resend requires `RESEND_API_KEY`. Mailgun requires `MAILGUN_API_KEY` and
`MAILGUN_DOMAIN`. Set `RESEND_BASE_URL` or `MAILGUN_BASE_URL` for a
custom endpoint. Construction reads configuration only. A provider or
file receives the message when the app submits it.
[Shared settings cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/mail-environment-v1.json) · [Source and package fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-mail-environment.mjs)

### Send transactional mail

Send `POST /api/notifications/direct` with `{ "noteId": "NOTE_ULID" }` to
record and immediately submit a fixed message about your own note. The route
uses your current account address and sends even when your preference is
`inApp`. A successful response is `201` with `id`, `status: "sent"`, and
the provider's `reference`. An unsuccessful provider attempt returns
`502` and leaves a failed history row. Inspect `GET /api/notifications`
for these records with `inAppId: null`.

Notes uses the configured file outbox or a loopback HTTP simulator. In HTTP
mode set `DB3_NOTES_NOTIFICATION_PROVIDER` to `resend` or `mailgun`, leave
the outbox unset, and configure `MAIL_FROM` plus the matching provider
settings. These are `RESEND_BASE_URL` and `RESEND_API_KEY`, or
`MAILGUN_BASE_URL`, `MAILGUN_API_KEY`, and `MAILGUN_DOMAIN`. The simulator
uses synthetic credentials. App and provider origins are loopback.

Each direct submission creates its own history row. A Resend retry of
the same note carries the same request key and can recover the provider's
original receipt after a lost response. The queue uses the normal
per-notice mail identity. The shared gate checks both provider adapters,
direct and worker delivery, refusal, redirect refusal, and stable Resend
retry identity. Go uses multipart form fields for Mailgun. The pinned
TypeScript and Rust adapters use URL-encoded fields.
[Shared Notes mail fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-notifications.mjs) ·
[Resend retry contract](https://resend.com/docs/dashboard/emails/idempotency-keys) ·
[Mailgun send API](https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun/messages/post-v3--domain-name--messages)

## Preview metered usage

The Notes console uses the checked-in `db3/billing.json`. Apply the normal
Notes migration and run these commands through the edition's console.

| Command | Inputs and result |
| --- | --- |
| `notes:usage:start` | `OWNER RESOURCE PRICE TIME` starts a monthly or daily price. A new price closes and opens spans in one commit. The same price keeps its first start. |
| `notes:usage:stop` | `OWNER RESOURCE TIME` closes the current span. Repeating a completed stop preserves its original time. |
| `notes:usage:record` | `OWNER RECEIPT PRICE QUANTITY TIME` records a counted use. The first committed receipt for a globally unique key wins. |
| `notes:usage:preview` | `OWNER TIME` returns the UTC month to date with `period`, `lines`, `amount` in minor units, and `currency`. |

Supply RFC 3339 times. Spans and counted receipts are recorded at UTC second
precision. The preview clips usage to its half-open period. It counts the
union of one resource's spans at a price, rounds monthly pricing to started
hours with a 672-hour cap, and counts each touched UTC day once for daily
prices. Counted prices sum their unique receipts. Lines sort by price and
resource in code-unit order. Positive amounts can carry one configured
platform fee as the last line.

Applications choose the authorized billing owner and stable resource and receipt
identities. Notes exercises the service from its trusted operator console.
The versioned scenario checks separate processes, ownership, duplicate
starts and receipts, period boundaries and rollback of a refused resize.
[Shared usage fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-usage-v1.json) · [Console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-usage.mjs)

## Collect metered invoices

The first close saves the amount, currency, lines and payment route for each
owner and UTC start month. Rerun the close after a lost response to reuse the
provider idempotency key. A late usage receipt can affect the preview.
The issued invoice retains its original lines. Pending and failed invoices
can become paid through a verified result for the billed customer. A
complimentary invoice keeps its lines and settles without a provider call.
Zero metered amounts produce no invoices.

Use a local Notes database and enable `DB3_NOTES_INVOICE_SIMULATION=1` on
each `notes:invoices FILE` invocation. Use RFC 3339 instants. Each JSON file
contains one operation. For example, record a use with
`notes:usage:record workspace export-1 export.use 2 2026-12-15T10:00:00Z`,
then use these four inputs in order.

```jsonc
// configure.json
{ "action": "configure", "owner": "workspace", "at": "2026-12-01T00:00:00Z", "savedCard": true }
// close.json
{ "action": "close", "start": "2026-12-01T00:00:00Z", "end": "2027-01-01T00:00:00Z", "at": "2027-01-01T10:00:00Z",
	"payment": { "providerId": "in_notes_1", "status": "pending", "payUrl": "https://notes.example.test/payment" } }
// event.json
{ "action": "event", "owner": "workspace", "at": "2027-01-02T10:00:00Z",
	"payment": { "providerId": "in_notes_1", "status": "paid" } }
// history.json
{ "action": "history", "owner": "workspace" }
```

`close` reports totals and the simulator's captured requests. The final
history contains one paid invoice for 16 minor units. Set
`"complimentary": true` on a `configure` input to try a free account.
The console uses scripted payment responses and synthetic customers.
[Shared invoice fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-invoices.mjs)

## Open Stripe billing

Migrate Notes. Set `DB3_NOTES_INVOICE_PROVIDER=stripe` and
`DB3_NOTES_STRIPE_API_KEY` on the console, and leave simulation unset. Use a
Stripe test key for sandbox exercises. The TypeScript workspace provides
`@db3.ai/billing-stripe`. To install it in a standalone TypeScript starter,
prepare the compiled private archive from the framework workspace:

```sh
npm run framework:package -- --package billing-stripe
npm pack ./dist/framework-packages/billing-stripe
```

Install the resulting tarball in the starter. It runs with the compiled Notes
server in Node.js. Go and Rust include the adapter.

Pass one JSON file at a time to `notes:invoices`. `card-setup` creates the
owner's Stripe customer and returns a hosted card setup URL. `portal` uses
the linked customer and your Stripe account's default portal configuration.
Supply a return URL owned by the application. [Stripe portal setup](https://docs.stripe.com/api/customer_portal/sessions/create)

```jsonc
// setup.json
{ "action": "card-setup", "owner": "workspace", "name": "Notes workspace", "email": "billing@example.test",
	"returnUrl": "https://notes.example.test/billing", "at": "2026-12-01T00:00:00Z" }
// portal.json
{ "action": "portal", "owner": "workspace", "returnUrl": "https://notes.example.test/billing" }
// close.json
{ "action": "close", "start": "2026-12-01T00:00:00Z", "end": "2027-01-01T00:00:00Z", "at": "2027-01-01T10:00:00Z" }
```

Configure the [signed callback](#receive-signed-invoice-events) before
completing card setup. Record usage, close the UTC month, then read `history`.
Invoices needing authentication stay pending with a hosted payment URL.
A verified decline starts the existing grace period. Use the same period
to retry an interrupted close.

Billing binds the Stripe draft before adding items or attempting payment.
A retry checks any attached lines against the saved invoice and adds only
missing items. A draft with conflicting items requires reconciliation.
A bound invoice already paid at Stripe settles locally without another
payment request. [Stripe idempotency](https://docs.stripe.com/api/idempotent_requests)

The shared fixture uses a simulated `DB3_NOTES_STRIPE_API_ORIGIN` and checks
lost responses, expired request keys, failed writes and payment outcomes.
[Shared Stripe test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-stripe-invoicing.mjs)

## Buy a credit pack with Stripe

Configure a price and credit quantity under `credits.<bucket>.packs` in
`db3/billing.json`. Notes includes `notes-20` in the `ai` bucket. Use the
[Stripe console setup](#open-stripe-billing) and enable the
[signed callback](#receive-signed-invoice-events). Pass each input separately
to `notes:invoices`, then visit the returned Checkout URL in the Stripe
sandbox. Omit `wallet` to buy credits for the owner's default wallet.

```jsonc
// pack.json
{ "action": "pack-checkout", "owner": "workspace", "bucket": "ai", "pack": "notes-20",
	"wallet": "note:sample", "name": "Notes workspace", "email": "billing@example.test",
	"returnUrl": "https://notes.example.test/billing", "at": "2026-12-01T00:00:00Z" }
// purchases.json
{ "action": "credit-purchases", "owner": "workspace" }
```

The signed completion confirms the purchased amount and grants the pack to
the selected wallet. A `db3_credits` coupon adds a separate grant. A completed
100% discount can grant the pack without collecting a card or issuing an
invoice. `credit-purchases` shows its zero-amount receipt. Check the balance
with [`notes:credits`](#spend-ai-credits).
[Stripe no-cost Checkout](https://docs.stripe.com/payments/checkout/no-cost-orders)

A failed local write rolls back the purchase and credits together. Redelivery
applies the saved receipt once. A refund revokes the pack's unspent credits
and records spent credits as debt. Future grants pay that debt first. The
separate coupon grant remains. A dispute or fraud warning also suspends paid
access. The same checks apply when the reversal arrives before completion.
[Shared credit pack test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-stripe-packs.mjs)

## Buy a pack with a saved card

Save a default card through [Stripe card setup](#open-stripe-billing) and
enable the [signed callback](#receive-signed-invoice-events). Run
`notes:invoices purchase.json` in Stripe mode from a trusted console.

```json
{ "action": "pack-buy", "owner": "workspace", "bucket": "ai", "pack": "notes-20",
	"wallet": "note:sample", "key": "notes-summary-purchase-1", "at": "2026-12-01T00:00:00Z" }
```

Use one key per intended purchase and reuse it after an interrupted command.
The owner, pack and wallet identify that request. Billing keeps the saved
amount, currency and payment route. Once bound, the same Stripe invoice
survives expired provider request keys.
[Stripe invoice payment](https://docs.stripe.com/api/invoices/pay) · [Stripe request keys](https://docs.stripe.com/api/idempotent_requests)

`paid` means the wallet grant committed. Pending authentication returns a
`payUrl` and waits for verified payment. A decline returns `failed` without
changing metered account standing. A verified payment can settle either
outcome later. Complimentary accounts grant locally. `credit-purchases`
lists both Checkout and saved-card purchases, including reversals.
[Shared saved-card test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-saved-card-packs.mjs)

## Start a billing plan

Declare a plan in `db3/billing.json` with a label, a `month` price, and
credit allowances by bucket. Notes Basic is metered from selection.
Notes Pro uses `"upfront": true` for its first month through Checkout.
Pass these inputs individually to the trusted Notes invoice console.

```jsonc
// select-plan.json
{ "action": "set-plan", "owner": "workspace", "plan": "notes-basic", "at": "2026-12-01T10:00:00Z" }
// checkout-plan.json
{ "action": "plan-checkout", "owner": "workspace", "plan": "notes-pro",
	"name": "Notes workspace", "email": "billing@example.test",
	"returnUrl": "https://notes.example.test/billing", "at": "2026-12-01T10:00:00Z" }
// read-plan.json
{ "action": "plan", "owner": "workspace" }
```

Use simulation for `set-plan` and `DB3_NOTES_INVOICE_PROVIDER=stripe` for
Checkout. Set `billFrom` to defer the first metered span while starting the
allowance immediately. A new plan or cancellation leaves credits already
issued valid through their current period. Set `plan` to `null` to cancel.

Enable the [signed callback](#receive-signed-invoice-events). The receiver
verifies the Stripe session, then commits the prepaid invoice, plan, credit
allowances and any coupon grant together. A 100% promotion can complete
without a card or Stripe invoice. A coupon's `db3_credits` goes to the first
configured plan bucket. Recurring usage starts the same UTC day and minute
next month, clamped to its last day when necessary. Review both invoices
with `history`. A failed renewal follows the account grace policy.
[Stripe session retrieval](https://docs.stripe.com/api/checkout/sessions/retrieve) · [Stripe no-cost Checkout](https://docs.stripe.com/payments/checkout/no-cost-orders)

Plan-start listeners run after the commit and can retry on redelivery.
Make listener work idempotent. For the Notes demo, set
`DB3_NOTES_PLAN_STARTED_FILE` to a file in a private, writable directory to
write the latest `{ "ownerId", "plan" }` notification. The web role and the
trusted `replay-webhook` command use the same setting. The shared test blocks
a credit write and a listener separately, then checks replay, redelivery
and the first recurring invoice.
[Shared billing plan test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-billing-plans.mjs)

## Check billing standing and spend

Check an authorized owner's projected UTC month before adding or resizing a
paid resource. The projection extends open usage spans to month end, adds
the signed cost change, and includes the configured platform fee once. A
new account uses `newAccountSpendLimit` until its first paid invoice. A
limit override takes precedence. An allowed complimentary account bypasses
the spend limit.

The first failed invoice on an active account starts `graceDays` of paid
access. At the grace deadline access stops. A verified payment restores
access once all failed invoices clear. Disputes and fraud warnings put a
separate hold on the account. A refund updates the invoice history and
retains the first-payment record.

Use `notes:invoices FILE` in simulation mode. Supply the owner and an RFC
3339 `at` to each operation. These inputs continue the invoice example.

| Action | Inputs and result |
| --- | --- |
| `configure` | Set `savedCard` to `true` or `false` to save or remove the synthetic card. |
| `account` | Read `standing` and `hasBilling`, including the card display, month-to-date amount and `graceEndsAt`. |
| `spend` | Supply a signed `monthly` amount in minor units. Returns the month to date, projection, limit and any denial reason. |
| `limit` | Set `limit` in minor units. Use `null` to restore the configured policy. |
| `adjust` | Supply `providerId` and `adjustment` with `refunded`, `disputed` or `fraud_warning`. |

```json
{ "action": "spend", "owner": "workspace", "at": "2027-01-02T10:00:00Z", "monthly": -4 }
```

[Shared billing policy fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-billing-standing.mjs)

## Receive signed invoice events

Migrate Notes and set `DB3_NOTES_STRIPE_WEBHOOK_SECRET` on the web role.
`POST /api/notes/billing/webhook` checks the raw JSON and `Stripe-Signature`
for `invoice.paid` and `invoice.payment_failed`. Applied events return
`200` with `{ "received": true }`. Invalid signatures or payloads return `400`.
[Stripe webhooks](https://docs.stripe.com/webhooks)

Add `DB3_NOTES_STRIPE_API_KEY` for card setup, pack and plan `checkout.session.completed`,
default-card `customer.updated`, `charge.refunded`, `charge.dispute.created`
and `radar.early_fraud_warning.created`. Setup sets the default idempotently.
Reversals use the charge's invoice payment and match its customer. The
account response shows brand, last four digits and expiry.
[Invoice Payments API](https://docs.stripe.com/api/invoice-payment/list)

Missing invoice binding or failed Stripe lookups return `503`. After a
receipt is saved, redelivery authenticates the ID and reuses the receipt
without another Stripe request. A write failure leaves it ready for replay.
A late decline preserves a recorded payment. In simulation, pass this file
to `notes:invoices` to replay the saved event.

```json
{ "action": "replay-webhook", "eventId": "evt_notes", "at": "2027-01-02T10:00:00Z" }
```

The fixture overrides `DB3_NOTES_STRIPE_API_ORIGIN` for local Stripe responses.
[Shared webhook test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-billing-webhook.mjs)

## Notes private attachments

Sign in and create a note. Use its ID in the collection path and your current
session cookie for every request. Set `NOTES_SESSION_COOKIE` to the name-value
pair returned by your edition. The default upload range is 1 byte through 1 MiB with
an exact Origin and `X-Filename`. Use `application/octet-stream` for a
general download. Use `image/png`, `image/jpeg`, `image/webp` or `image/gif`
for an image the Notes assistant can read. The declared image type must
match the file signature.
[Document uploads](#attach-a-document-to-an-ai-turn)
Use a filename of at most 120 ASCII characters, beginning with a letter or
digit. Subsequent characters may also include spaces, dots, underscores and
hyphens. End the filename without a space.

```sh
curl "$NOTES_ORIGIN/api/notes/$NOTE_ID/attachments" \
	--cookie "$NOTES_SESSION_COOKIE" \
	--header "Origin: $NOTES_ORIGIN" \
	--header 'Content-Type: application/octet-stream' \
	--header 'X-Filename: Meeting notes.bin' \
	--data-binary @meeting-notes.bin
```

| Action | Result |
| --- | --- |
| `POST /api/notes/{id}/attachments` | `201` with `{ attachment: { id, name, size, mimeType } }`. Reusing a filename creates a separate file. |
| `GET /api/notes/{id}/attachments` | `200` with `{ attachments: [...] }`, up to 100 files ordered by descending file ID. |
| `GET /api/notes/{id}/attachments/{fileId}` | `200` with the original bytes, exact length, attachment disposition, `nosniff` and `Cache-Control: private, no-store`. |
| `DELETE /api/notes/{id}/attachments/{fileId}` | `204` after removal. Send the exact Origin. |
| `DELETE /api/notes/{id}` while files are attached | `409`. Remove the files first. |

An absent session returns `401`. A foreign Origin on a write returns `403`.
A missing or foreign note or attachment returns `404`. Empty content or an
invalid filename returns `400`, oversize returns `413`, and the wrong content
type returns `415`. Image bytes with a mismatched signature return `400`.
Notes serves the original attached bytes as a private download.

An application's scoped website media and db3 Cloud's environment storage both
check the target resource before opening streams. Notes applies the same
pattern using a scoped library plus its own note-to-file association. SQL
protects the note during adoption. Object storage and SQL commit separately,
so interrupted adoption can leave an unlinked file for reconciliation.

The same launcher command used for Notes realtime verifies binary transfer,
same-name uploads, foreign access, size limits, cleanup and restart against
isolated disks and databases.
[Shared attachment fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-attachments-v1.json) ·
[TypeScript](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#attach-private-files)

The local attachment path uses existing stream and SQL interfaces in all
three editions. Go uses its standard library and existing MariaDB driver.
Rust reuses Tokio's stream adapter with its local storage profile.

### Browse private media folders

Each authorized library has a stable root. Nested folders retain their parent,
root and original metadata when concurrent creators reuse a path. A placement
links an existing file to the tree and gives duplicate names a suffix such as
`report-2.txt`. The file ID and download bytes are independent of its display
path. Deleting the file removes its placements and keeps its folders.

In Notes, post `folderPath`, an optional `name` and optional `meta` to
`/api/notes/:id/attachments/:fileId/placements`. Read the tree at
`GET /api/notes/:id/attachment-tree`. An attachment can be placed only under
the note that already owns it. The shared case checks concurrent requests,
private downloads, restart and deletion. Native upgrade tests retain older
files and existing placement paths.
[Media tree cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/media-tree-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-media-tree.mjs)

### Share media paths with file versions

Folders, placements and versioned files share one path namespace per library.
Writing to a placed file keeps its item ID and ancestry and creates an immutable
revision. Its previous file remains available by revision ID. A managed upload
chooses the next available name, including when a folder occupies the requested name.

Notes returns HTTP 409 when a workspace file would replace a folder or require
a file to be its parent. Competing writes to a file share one item ID. Retirement
releases its path and leaves cleanup addressable by the old item ID.

Go and Rust project pre-existing version heads into the tree with their original
IDs and receipts. If legacy catalogs independently claimed overlapping paths,
the affected library's reconciliation stops before changing any of its identities.
[Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-media-tree.mjs)

### Write a revision by stable item ID

Post `{"content":"# Revised brief"}` to
`/api/note-workspaces/{workspace}/files/{item}/versions`. Notes returns
HTTP 201 and the new `file.version` for the same item and path. The framework
inherits the current filename, MIME type and source label when omitted.
Optional metadata describes the new revision.

Concurrent edits retain their own immutable revisions. Publication verifies
the item ID after streaming finishes. An item retired during the upload
returns HTTP 404, and the staged file is removed after rollback.
[Shared Notes case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-media-tree.mjs)

### Read spreadsheet pages

Use an authorized managed CSV, TSV or XLSX file and a one-based `from`
row with a `count`. Omit `sheet` for the first workbook sheet. Named
sheet lookups use the workbook's exact names. A page returns `sheets`,
`sheet`, numbered `rows` with text `cells`, and `more` when a further
row exists. A `count` of zero checks for a row at or after `from` and
returns an empty page. CSV and TSV return an empty sheet list and a null
sheet.

Delimited files preserve blank records, quoted separators, quoted line
breaks and trailing empty cells. XLSX preserves sparse positions,
sheet order, stored booleans and cached formula results. Date cells
remain Excel day numbers. The native readers bound page memory and XLSX
archive size, stage workbooks privately, and read only the selected sheet
and the shared strings that its page uses.

The Rust API and worker profile reads CSV and TSV. Enable
`spreadsheet-xlsx` to add workbook parsing to that profile. The default
Notes build includes the feature.
[Shared spreadsheet fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/spreadsheet-rows-v1.json)

Verify source and installed editions with these cases. The media case reads
saved files through the public APIs. The Notes case checks the same stored
cell values in a separate worker, with a simulated model and scoped attachments.

```sh
node contracts/check-data.mjs ../go ../rust --case data.spreadsheet-pages.v1
node contracts/check-ai.mjs ../go ../rust --case ai.spreadsheet-inputs.v1
```

## S3-compatible storage

Cloud provides named disks in `DB3_STORAGE_DISKS`. For an S3 disk, the
application selects the name and reads the bucket, endpoint, region, prefix,
path-style setting and credentials. The same JSON declaration works when
opening the TypeScript driver, Go's optional S3 module or Rust's
`s3-storage` feature.

An explicit URL template with `{uri}` places the URL-encoded key at that
position, including its disk prefix. The endpoint and path-style setting
govern provider requests.

Inspect a file's size, modification time and MIME type on its named disk.
A listing reads pages as the caller consumes them. Shallow listings include
immediate directories. Recursive listings preserve file sizes, modification
times and directory markers when the provider returns them.

An S3 copy waits for confirmation and retains the source. Move deletes the
source after the same confirmation. The shared fixture checks copied MIME
types and preserves the source and previous destination after a refused,
incomplete or truncated acknowledgement. It also verifies that ending a
listing early leaves the remaining page unread.
[Amazon S3 CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html)

```sh
node contracts/check-editions.mjs ../go ../rust --object-storage
```

The optional gate uses a disposable loopback bucket and verifies that signed
requests carry the configured synthetic session token.
The Go core build excludes the AWS modules. Rust builds its S3 tests with
`s3-storage` enabled. TypeScript resolves the S3 packages on first use and
retains the package declarations for existing S3 consumers.

[Shared S3 fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-s3-v2.json)

### Report whether an S3 object was deleted

Use `disk.delete(path)` in TypeScript, `disk.DeleteFile(ctx, path)` in Go,
or `disk.delete(path).await` in Rust. Go resolves this capability through
`disks.FileDeleter(name)`. A successful result reports whether HEAD found
the object. Each edition sends DELETE even after HEAD returns 404. A failed
HEAD stops the operation. A failed DELETE returns an error, including a
404 returned by DELETE itself. Coordinate concurrent writes to the same
key in the application.

In the Notes console, call `app().storage.disk('archives').delete(path)` in
TypeScript or `app().call('storage:delete', { disk: 'archives', path })` in
Go and Rust. Configure `archives` as a named S3 disk. Go's `Disk.Remove`
supports one-request cleanup when the caller only needs an error result.

[Shared deletion fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-s3-delete-v1.json)

### Write a multipart S3 object

Pass a readable stream to the selected disk. Use `writeStream` in
TypeScript, `Disk.Write` in Go and `StorageDisk::write_stream` in Rust.
Go reuses one private staging file for sequential 8 MiB parts. Rust
uses sequential 8 MiB buffers. TypeScript streams through its AWS SDK
uploader. The provider publishes the object after it accepts the
ordered parts and confirms completion. [S3 multipart limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html)

A multipart completion must carry a valid success document with an ETag.
The HTTP status can arrive before an S3 error document. When a write
fails after initiation, the adapter aborts the known upload ID. The
shared fixture rejects a part, refuses completion within HTTP 200,
omits the completion ETag and interrupts a source stream. Each case
checks that the previously published object remains readable and the
fixture holds zero pending multipart parts.
[CompleteMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html) ·
[AbortMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html) ·
[Versioned multipart fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-s3-multipart-v1.json)

```sh
node --import tsx contracts/test-storage-s3.mjs ../go ../rust
```

## Notes attachment disks

Set `DB3_NOTES_DISK` to the default for new Notes files. Use
`DB3_STORAGE_DISKS` to define named local disks and buckets. The default
upload disk is `local`. Each attachment records the disk that received its
bytes. Keep that name and binding available while the disk holds attachments.
When a process lacks the recorded disk binding, its reads and deletes fail.
The file and its association are available again when the binding is restored.

The Go upgrade assigns earlier file records to the existing `local` binding.
Run the upgraded Go build on every Notes instance before choosing a second
upload disk. Use the S3-enabled executable for S3 on Go and enable
`s3-storage` on the Rust demo. The ordinary Go build keeps the AWS SDK
outside its dependency graph.

```sh
node contracts/check-data.mjs ../go ../rust --case data.notes-attachment-streams.v1
node contracts/check-editions.mjs ../go ../rust --durable --object-storage
```

Set `DB3_NOTES_ATTACHMENT_MAX_BYTES` to the web role's byte limit for
incoming attachments. The default is 1048576 (1 MiB) and the configurable
range is 1 to 67108864 bytes (64 MiB). A stream over the limit returns HTTP
413, including when the worker is still reading a declared type's signature.

The Handle Data case uses source and freshly packaged Notes projects. It
writes local files, selects a simulated bucket with a 10 MiB
request budget, and sends a private attachment in multiple parts. An
oversized stream returns HTTP 413, and a refused completion fails before
Notes adopts the attachment. The launcher then restores its default local
write disk and still reads and deletes the saved multipart object by its
recorded bucket binding.

## Discover storage disks

List the app's configured, host-provided and registered disk names before
selecting a disk. Discovery deduplicates names, orders them like JavaScript
strings and marks the default. A known name can require an optional provider.
The inventory is available before a provider opens and omits its configuration.
Driver labels come from app configuration. An unlabelled `local` disk reports
`local`, and other unlabelled disks report `null`.

In TypeScript, `storage.diskNames()` and `storage.defaultDiskName` expose
discovery. Go `DescribeDisks` and Rust `describe_disks` merge known names
before opening drivers. Native `DiskNames()` and `disk_names()` list bound
instances. Notes uses its selected write disk as the default and retains the
separate `local` name for existing files.

[Shared inventory cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-inventory-v1.json) · [Source, Notes and package runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-inventory.mjs)

## Register a custom storage provider

Declare a named disk with a driver and its private settings. A host binding
with the same name takes precedence over app configuration. Registering a
driver leaves its disks unopened until lookup. Successful opens are reused.
A missing driver or failed open can be retried. Re-registering the factory
applies to unopened disks. To change an opened binding, explicitly bind a
replacement instance. Code holding an earlier handle can still use it.
Native concurrent opens for one name share the successful binding.

TypeScript uses `storage.registerDriver` and `storage.setDisk`. Go uses
`storage.ConfigureDisks`, `RegisterDriver` and `SetDisk`. Rust uses
`ConfiguredStorage` with async factories and `Media::with_disk_lookup`
for managed files. Use `Storage` for prebound Rust disks.

Set `DB3_NOTES_DISK=archives` and declare this disk in `DB3_STORAGE_DISKS`.
The app's registered factory opens a private local archive. New attachments
carry the archive name. Notes can still download them after switching the
default to another disk.

```json
{"archives":{"driver":"notes-archive","archiveRoot":"/srv/notes/archives"}}
```

[Provider cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-providers-v1.json) · [Source, Notes and package runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-inventory.mjs)

## Read stored bytes and text

Stream large files and close the reader when you stop consuming it. The local
disk releases its file descriptor and the S3 disk closes its response body.
Use an explicit byte limit for buffered reads. TypeScript uses
`readStorageBytes`, Go uses `storage.ReadBytes`, and Rust uses `disk.get`.
The limit covers observed bytes. An oversized file fails without returning
partial contents. A limit of zero accepts an empty file.

Default text reads decode UTF-8, consume one leading BOM and replace malformed
sequences. Named encoding reads preserve the UTF-8 BOM and support ASCII,
Latin-1, UTF-16LE, hex, base64 and base64url. Go and Rust string reads use
U+FFFD for unpaired UTF-16 surrogates. Read the bytes to retain exact code units.

The Notes console reads staged exports with `storage:local` in the native
editions and the storage API in TypeScript. The shared fixture verifies the
same text and bytes on local and S3 disks, including excess and truncated
responses.
[Shared read cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-reads-v1.json) · [Disk process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-s3.mjs) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-inventory.mjs)

## List stored files

Open a named disk and stream one directory or its descendants. A local
listing returns paths and kinds without opening individual files. An S3
listing returns file sizes and any provider modification times from its
pages. A missing S3 size becomes zero for files. Directory markers and
common prefixes expose directory entries without file metadata.
[Amazon S3 object metadata](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html)

Use the file-stat API for a complete metadata lookup of a selected file.
In the Notes console, TypeScript uses the public disk listing. Go and
Rust expose `storage:list` with `disk`, `path` and `deep`. The native
preview returns up to 1,000 `entries`, a `truncated` flag and only the
metadata present on each listed entry.
[Shared listing fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-listings-v1.json) · [Storage and Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-s3.mjs)

## Inspect and publish local files

Declare a named local disk with `driver: "local"` and a `root` in
`DB3_STORAGE_DISKS`. Open the Notes console to inspect a staged artifact and
publish it within that disk. File metadata includes size, modification time
and content type. The host path is for trusted processes. A configured
`url` supplies a delivery address.

Conformance checks the native MIME tables against the pinned TypeScript
adapter's catalogue. Refresh the tables with
`node contracts/sync-storage-mime.mjs ../go ../rust --write`.

Select the named disk with `app().storage.disk(name)` in TypeScript,
`disks.FileDisk(name)` in Go or `storage.disk(name)` in Rust. The Go `FileDisk`
interface exposes `Stat`, `List`, `Copy` and `Move` for local and S3 providers.
Rust's `copy` takes a byte limit. The Notes console exercises local export
publication in all three editions.

```js
const op = (operation, path, options = {}) =>
	app().call('storage:local', { disk: 'archives', operation, path, ...options });
await op('list', 'exports', { deep: true });
await op('stat', 'exports/draft.json');
await op('move', 'exports/draft.json', { to: 'exports/current.json' });
```

The console also supports `copy`, `exists` and `delete`. The fixture
checks listings, metadata, source retention after a copy and the published
file from a replacement console. On Unix, a fresh copy or replacement
keeps the source mode, including private, public and group-readable
permissions. A move retains the mode and removes the old name. Native
service tests also verify that an oversized copy preserves the previous
file's contents and mode.
[Shared local disk fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-local-storage-v1.json) ·
[Notes console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-script-console.mjs)

## Use portable storage paths

Local and S3 disks resolve backslashes, repeated separators and dot segments
to the same disk-relative key. A parent segment can only remove an earlier
segment inside the requested disk. Validation checks each original segment,
including reserved Windows names, ASCII controls and trailing dots or spaces.
The resolved key also passes the adapter's Unicode character check. File
operations require a file key. Listing can select the explicit directory root.

Use the spelling returned by the disk listing to identify a stored object.
For earlier native data, Go exposes `ReadStored` and Rust exposes
`read_stored` for an exact key the application already authorized.
Rust Media opens and retires the persisted key after a change to the
application's default write disk.

The fixture exercises aliases through put, read, stat, list, URL, copy, move
and delete on both providers. It seeds older local filenames and S3 keys
to verify exact listing and recovery. The Notes console also resolves
aliases through its archive commands. The native Unicode tables match
the pinned TypeScript adapter via `contracts/sync-storage-path-unicode.mjs`.
[Shared keys](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/storage-paths-v1.json) ·
[Storage verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-storage-s3.mjs) ·
[Notes media verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-media-visibility.mjs)

## Back up an application database

Register the application's backup handler on the active database. The service
forwards the request and returns its receipt or error. Calling before
registration reports a configuration error.

On the Notes MariaDB worker, set `DB3_NOTES_BACKUP_CLIENT_FILE` to a private
options file for its database server and `DB3_NOTES_BACKUP_DIR` to a private
directory. Install `mariadb-dump` on PATH. Submit `demo.database-backup` to
`notes-backups` with a canonical ULID `backupId`, a millisecond UTC
`createdAt` and a `manual` or `schedule` trigger. The worker publishes
`database.sql` and `manifest.json` under the backup ID with size and SHA-256.
Replay reuses the verified archive. A conflicting request with the same ID fails.
A published manifest whose SQL is missing or differs from its recorded checksum
produces a terminal integrity failure. The worker keeps the original archive
identity. Once the matching SQL is restored, replay can verify it again.

The Handle Data gate tests source and fresh Notes projects. It restores the
manual and scheduled backup requests into a separate disposable database,
checks replay, and verifies cleanup and retry after a failed dump. Set
`DB3_TEST_DATABASE_URL` to disposable loopback MariaDB with `mariadb` and
`mariadb-dump` on PATH.

```sh
node contracts/check-data.mjs ../go ../rust --case data.notes-database-backup.v1
```

Use `--database-backup` to include the fixture in `contracts/check-editions.mjs`.

[TypeScript Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#back-up-an-application-database) ·
[Go Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#back-up-an-application-database) ·
[Rust Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#back-up-an-application-database)

## Preview private images

Send `GET /api/notes/:id/attachments/:fileId/image?w=640` with the owner's
session. The route checks the note and its attachment association before opening
storage. Supply a width from 1 to 4096, or omit it to retain the original size.
The renderer reads the first `w` and ignores unrelated query parameters.
JPEG, PNG, WebP and AVIF produce upright, quality-82 WebP previews with the
source aspect ratio and transparency, bounded by the original dimensions.
Animated WebP uses its first frame.
GIF streams through unchanged. Download the stored attachment separately.

Set `DB3_NOTES_IMAGE_CACHE_DISK` to a named disposable disk in
`DB3_STORAGE_DISKS`. Without it, the renderer uses the attachment's recorded
disk. `DB3_NOTES_IMAGE_CACHE_PREFIX` defaults to `image-cache`. The renderer
stores output under `<prefix>/v1/<file-id>/w-<width>.webp` or `original.webp`.
It regenerates evicted variants and removes a file's variants during deletion.
Use the same cache binding in roles that read and delete attachments.

The Handle Data gate checks private access, width selection, cache reuse and
eviction, orientation, GIF passthrough and cleanup against source and fresh
packages. After web replacement it checks that an attachment still uses its
recorded disk for fallback previews.

```sh
node contracts/check-data.mjs ../go ../rust --case data.notes-image-variants.v1
```

[Versioned image fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-image-variants-v1.json) ·
[Process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-image-variants.mjs)

## Reconstruct uploaded images

Send `POST /api/notes/:id/attachments/image` with the owner's session, the
app origin, an `X-Filename` basename and a PNG, JPEG, GIF, WebP or AVIF body
declared by `Content-Type`. The upload limit is the lesser of the Notes limit
and 32 MiB. Notes returns HTTP 201 after it stores the reconstructed image,
places it at the root of the note's media tree and links it to the note.
Read `/api/notes/:id/attachment-tree` to see its placement. Matching names
get separate paths such as `scan.png` and `scan-2.png` and separate file IDs.
Download the file from `/api/notes/:id/attachments/:fileId`.

Reconstruction keeps the input format, applies orientation and writes fresh
bytes without source metadata or trailing data. It preserves GIF and WebP
frames. The animated WebP case checks order, delay, loop count and transparency.
Unsupported content types return HTTP 415 and malformed rasters return HTTP 422
without adding an attachment or storing a file. Use `/attachments` to retain
original bytes. A refused placement or definite note association failure
cleans up the new managed image. Reads and deletion use the recorded disk
after the write default changes. The fixture builds Rust with `image-avif`.
[Process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-image-variants.mjs)

## Write public and private media

A managed write records the chosen disk and visibility with the immutable file
ID. Private access is the default. For public access, the Unix local disk
sets public-read file permissions. The S3 adapter sends the declared MIME
type and a `public-read` ACL on a single upload or at multipart initiation.
Directories, bucket policies and application routes determine delivery.
Existing media rows in native editions acquire private visibility on upgrade.

Notes publishes a raster through `POST /api/notes/:id/public-images`. Use the
owner's session, app origin and canonical raster headers described above.
Read the address in the HTTP 201 `Location` header without a session. Notes
matches both the saved file visibility and its adoption by that exact note.
The owner retires the public image through
`DELETE /api/notes/:id/attachments/:fileId`.

Run the shared case against a disposable loopback MariaDB. The Handle Data
gate builds `examples/notes-s3` and Rust `db3-demo` with S3 storage and image
processing for both source and freshly installed packages.

```sh
node contracts/check-data.mjs ../go ../rust --case data.managed-upload-visibility.v1
```

The edition checks also run this fixture when using `--durable --object-storage`.
The case reads real local file permissions and uses a loopback S3 fixture to
assert anonymous access, MIME metadata and multipart ACL propagation. It
checks private and cross-note denial, restart with a different default disk,
and retirement from the app and the recorded disk.
[Process verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-media-visibility.mjs)

## Choose managed upload types

Choose the kinds an upload route accepts from the managed image and document
catalogue. The image preset includes PNG, JPEG, WebP and GIF. The document
preset includes PDF, Word, Excel, CSV, TSV, Markdown and plain text. The
file chooser helper emits ordered, dot-prefixed extensions for those kinds.

The generated OpenAPI operation for a managed upload has an `x-db3-upload`
object with `accept` and `maxBytes`. Use `accept` for the file input and
`maxBytes` for early size feedback. If the route declares per-kind limits,
the operation lists their byte counts in `maxBytesByType`. A route that
accepts any file kind publishes an empty `accept` string. The server verifies the session,
workspace activation, file extension, signature and streamed byte count.
The stored MIME type comes from the admitted file kind.

Install `workspace_notes`, create a workspace with `POST /api/note-workspaces`
and activate the feature for that workspace. In Notes, open **Workspace files**
for that workspace. The shipped browser form reads the live operation policy.
It accepts `.md`, `.markdown`, `.txt`, `.pdf` and `.png` up to 1 MiB. Notes
streams an admitted file to `/imports` in the workspace library and renders
the receipt's private download link. Uploading in a different workspace uses
its own authorized library.

[Catalogue fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/media-upload-types-v1.json) · [Browser verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspace-uploads.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#choose-managed-upload-types) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#choose-managed-upload-types) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#choose-managed-upload-types)

Notes also supports the resumable upload protocol below on the managed
file route. Replaying a completed upload returns the original file receipt.
The media service commits a scoped publication receipt with the file's
placement so a retry can recover the file after a successful database commit
and an interrupted staging write.

## Stream directly to a workspace disk

Enable Workspace Notes for an owned workspace. The workspace's
`/storage/file` action admits a named disk and a slash-separated file
path. Omitting the path uses the name sent by the client. It writes the
file to the app's workspace prefix on that disk and returns `disk` and
`path`. The matching GET streams the stored file within the same scope.

The `/storage/import` action accepts text files up to 64 KiB and PDF
files up to 128 KiB. The route applies the file-kind limit to both raw and
resumable requests. Raw uploads use `application/octet-stream` and a
URI-encoded `X-File-Name` header.

For a resumable upload send `POST` with `Tus-Resumable: 1.0.0`,
`Upload-Length` and the file name. The returned `Location` preserves
the disk and path query. Send each part to that address with `PATCH`,
`Upload-Offset` and `Content-Type: application/offset+octet-stream`.
`HEAD` returns the saved offset and length. A stale offset returns 409.
`DELETE` cancels the staging session. Authentication and workspace
activation are checked again on each request.

Set `DB3_NOTES_UPLOAD_DIRECTORY` to a private directory shared by the
Notes web processes. After the last part, the app's writer receives
the complete bounded stream. The prior disk file stays readable until
the replacement is committed. A repeated final part returns the saved
receipt. If the writer committed before the receipt was saved, an app-owned
writer can receive the complete stream again. Notes replaces the authorized
file at the same path.

[Media fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/consumer-resumable-upload-v1.json) · [Disk fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/consumer-storage-upload-v2.json) · [Shared Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-resumable-uploads.mjs) · [TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#stream-directly-to-a-workspace-disk) · [Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#stream-directly-to-a-workspace-disk) · [Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#stream-directly-to-a-workspace-disk)

## Notes webhook

The Notes applications use `note-intake.flow.json` and the token setting
`NOTE_INTAKE_TOKEN`. Launch the chosen edition with its webhook option and use
its HTTP base URL in `NOTES_ORIGIN`.

```sh
curl --request POST "$NOTES_ORIGIN/_db3/flows/note-intake/web" \
	--header "Authorization: Bearer $NOTE_INTAKE_TOKEN" \
	--header 'Content-Type: application/json' \
	--header 'Idempotency-Key: notes-local-1' \
	--data '{"body":"Meeting notes"}'
```

The response is HTTP 202 with `runId`, `status: "accepted"` and `duplicate`.
Submitting the same normalized inputs with the same key returns that run ID
again. Submitting different inputs with the same key returns HTTP 409. The
worker runs the private branch by default. The shared runner checks the
receipt and completed output using each Notes application's normal bootstrap
and its own MariaDB schema.
[TypeScript Starter](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#notes-webhook) ·
[Portable Notes graph](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/note-intake.flow.json)

## Notes hosted form

With workflow triggers enabled, open
`/_db3/flows/note-intake/intake/form` on the edition's HTTP origin. The form
accepts a note body and starts the private workflow. The thank-you page
acknowledges acceptance. The worker records the eventual output.

A `trigger.form` declaration uses the flow's inputs and their editor hints.
Set `fields` to control which inputs appear and in what order. Invalid input
returns HTTP 422 with the entered values. `embedOn` sets allowed parent
origins for embedding. Each list entry holds one source expression, such
as `https://notes.example.test` or `'self'`.

For a guarded form, set `turnstileSiteKey` to a public setting reference such
as `{{env.NOTES_SITE_KEY}}` and `turnstileSecret` to a server-only reference
such as `{ "secret": "NOTES_CHALLENGE_SECRET" }`. The host verifies the
challenge before it starts durable work. The shared cases simulate its
provider responses. [Cloudflare Siteverify](https://developers.cloudflare.com/turnstile/get-started/server-side-validation/) ·
[Hosted form cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-forms.json)

## Schedule a queued job

Give an application job a named schedule and select its cadence. Minute
schedules accept an interval from 1 to 30 that divides 60. Hourly schedules
run on the UTC hour. Daily schedules use a local HH:MM and an IANA zone. A
skipped local time has no run that day. Each UTC occurrence of a repeated
local time has its own receipt.

A worker starts by queuing the next slot strictly after the current instant.
Two workers keeping the same schedule share one receipt and one delayed job
for that slot. A late delivery can still run. Its claim keeps the next future
slot before calling the handler, skipping other elapsed times. An extra
immediate run takes the first free labeled second in a 60-second window.
Two immediate requests in one second can both execute with distinct receipts.
Job side effects follow the queue's at-least-once delivery rules.

The Go and Rust delayed schedulers commit the occurrence and its queue job
in one MariaDB transaction. They defer a claim when preparing its successor
fails, preserving the application's attempt budget. The pinned TypeScript
worker records a scheduling failure and retries preparation on its own timer.
The continuous Rust scheduler's catch-up policy remains available for apps
that explicitly select it.

The durable fixture checks competing admissions, payload delivery through a
replacement worker, future scheduling on claim, and two same-second manual
runs. It also checks waiting-run cancellation by literal job prefix. Active,
retrying, unscheduled and excepted work stay in the queue. The native
cancellation methods commit each queue-job removal with its occurrence.
Hosts can restore future slots for a prefix after refusing a change.
The TypeScript and Rust app lifecycle cases keep the schedule available if
ordinary pending work blocks removal. Rust retires an unstarted delayed
delivery with its app state and keeps work with the same job name and
payload version through an offline upgrade. Catch-up deliveries must drain
before uninstall.
[Calendar and delivery cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/scheduler-v1.json) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#schedule-a-queued-job) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#schedule-a-queued-job) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#schedule-a-queued-job)

## Resolve a local scheduled time

Accept a valid ISO local date and time with a four-digit year and precision
from minutes through nanoseconds. Resolve it in a named IANA timezone. Use the
stored UTC instant for due-work queries and the selected timezone for the local
calendar day. A publishing app uses this split for publication targets and the planned
day displayed to editors. Validate before saving either value.

The `reject` policy refuses skipped and repeated civil times. `earlier` and
`later` select the corresponding UTC candidate. During a forward clock change
they shift the requested time by the size of the gap. `compatible` selects the
earlier repeat and shifts a skipped time forward. Offsets alone and invalid
calendar values return an error. Use the language's normal UTC input handling
for an already resolved instant.

Notes runs `notes:resolve-local-time LOCAL_DATETIME TIMEZONE [POLICY]` without
an application database. It prints the UTC `instant` and ISO `calendarDate` in
the requested timezone, or exits unsuccessfully with no result. The shared
fixture covers seasonal offsets, folds, one-hour and half-hour gaps, a skipped
calendar day, timezone aliases and fractional seconds.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-local-time-v1.json) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#resolve-a-local-scheduled-time) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#resolve-a-local-scheduled-time) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#resolve-a-local-scheduled-time)

## Operate the Notes schedule

Enable the Notes workspace summary with `DB3_NOTES_WORKSPACE_SUMMARY=1`
in TypeScript and Rust. In Go, migrate the host schema and install
`workspace-summary` through the app console. The same `scheduler:list`,
`scheduler:run demo.workspace-summary` and
`scheduler:history --limit=25 --status=queued` commands work in all three
edition consoles. Running a schedule acknowledges a durable submission.
A separate worker performs the summary. History reports the UTC occurrence,
schedule, state, queue job ID, consumed attempts and latest diagnostic.

The process check saves two private notes, closes web, and queues a manual
summary. A separate worker counts the notes. History shows the original queue
ID and the next hourly receipt. The Go case verifies authenticated wakeups and
delivery after reconnecting the worker relay.
[Process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-scheduler.mjs) ·
[TypeScript commands](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#operate-the-notes-schedule) ·
[Go commands](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#operate-the-notes-schedule) ·
[Rust commands](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#operate-the-notes-schedule)

## Notes scheduled workflow

Set `DB3_NOTES_WORKFLOW_WEBHOOKS=1` and share `DB3_NOTES_FLOW_FILE` between web,
worker and console. A directory loads regular top-level `*.flow.json` files with
unique IDs and names. The example runs at 07:30 in `Europe/London`.

A `trigger.schedule` accepts `every` of `minute`, `hour`, or `day`.
Minute and hourly schedules follow UTC boundaries. Daily schedules use
`at` in 24-hour HH:MM and an IANA `timezone`. The default is midnight UTC.
A skipped local time has no occurrence that day. A repeated local time
has one occurrence at each matching UTC instant.

`scheduler:list` shows `flows.<flow>.<trigger>` and its cadence.
`scheduler:run flows.note-intake.daily` claims a free UTC second and queues
an immediate delivery with its own receipt. Regular runs stay queued.
After a failed start, use `scheduler:run` to admit a fresh occurrence.
`queue:retry` records a replacement and its lineage. The worker rejects it
on the first attempt because the original delivery owns the occurrence.
`scheduler:history` keeps terminal status, attempts and diagnostics after
catalogue withdrawal and queue cleanup. Upgrade native apps with workflow
triggers enabled to copy earlier receipts whose queue rows are still available.
Bring native roles forward to receipt-aware versions before mixing versions
with manual starts and queue cleanup.
Custom Go consoles pass `flows.Durable` to `scheduler.RunCommand`. Rust uses
`GraphScheduleCommands` with `create_scheduler_commands_with_source`.

At delivery the worker queues the next future slot and resolves the workflow
by ID. Pending jobs can run late. Recovery reuses the accepted parent and
resumes its awaited child from the saved result.
[Portable Notes graph](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/note-intake.flow.json) ·
[Calendar and delayed delivery cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-schedules.json) ·
[Notes catalogue case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workflow-catalogue.mjs)

## Edit workflow definition files

Open an application-owned version 2 `.flow.json` directory. List regular files
in nested directories or read a definition by its stable ID. Each result keeps
the source-relative path and the SHA-256 revision of the exact file contents,
including formatting edits made outside the framework.

To replace a graph, supply the revision read with the draft. To create a graph
with a new ID, require the ID to be absent. New flows can choose a relative
`.flow.json` path and default to `<name>.flow.json`. Existing flows keep their
path through name changes. A stale revision, simultaneous writer or occupied
path returns a conflict and preserves the last committed file.

The local store holds a directory lock through the revision check and publishes
one complete replacement. Readers see a complete file during a save. If a
process is killed while saving, stop the writers before clearing the abandoned
`.db3-flow-write.lock` directory. A blocked save leaves the committed source
available for reading.

The file preserves named step order and distinguishes absent fields from
explicit JSON nulls. Layout coordinates round to the nearest integer, with
halfway ties toward positive infinity. Compile the saved graph against the
application's registered blocks before executing it.
[Cross-edition save fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-flow-definition-files.mjs) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#edit-workflow-definition-files) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#edit-workflow-definition-files) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#edit-workflow-definition-files)

## Open the Notes Workflow Designer

With durable workflows configured on a directory, sign in as the configured
Notes administrator and open `/notes/workflows`. The page and its API
require the current verified account and a sign-in within the last 15 minutes.
Saves also require the exact app origin.

The same browser editor reads the registered block catalogue, checks source
against the running edition's compiler and saves against the loaded file
revision. Notes keeps the existing top-level file path when a flow changes
name. If a draft is stale, reopen the flow and reapply the edit. Saved form
definitions take effect on the next request. Restart the workflow roles
after changing the schedule catalogue.
[Shared browser fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workflow-designer.mjs) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#open-the-notes-workflow-designer) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#open-the-notes-workflow-designer) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#open-the-notes-workflow-designer)

## Inspect and replay Notes workflow runs

Use the same recent administrator session as the Workflow Designer. Run
creation and replay also require the exact app origin. The browser uses
**Refresh runs** to read committed progress.

| Operation | Request | Response |
| --- | --- | --- |
| List runs by flow ID | `GET /api/workflow-designer/flows/{id}/runs` | `{ runs, total }` |
| Start the saved flow | `POST /api/workflow-designer/flows/{id}/runs` with `{ input }` | `202` with `{ run }` |
| Read a run | `GET /api/workflow-designer/runs/{id}` | `{ run, steps, events }` |
| Replay a run | `POST /api/workflow-designer/runs/{id}/replay` with `{ definition, input? }` | `202` with `{ run }` |

Run lists accept `status`, literal `search`, `page` and `perPage`. A run
retains its accepted definition revision and input. Steps are ordered by their
definition sequence, and timeline events by their committed sequence within
the run. Step diagnostics mask secret references. Where an older native run
predates capture, its timeline contains only events actually recorded.

Set replay `definition` to `original` for the saved snapshot or `latest` for the
current definition with the same workflow ID. A new run links back to the
selected run and reuses its input by default. Original replay works after the
source file is withdrawn.

[Shared browser fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workflow-designer.mjs) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#inspect-and-replay-notes-workflow-runs) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#inspect-and-replay-notes-workflow-runs) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#inspect-and-replay-notes-workflow-runs)

## Run an agent in a workflow

`agent.run` invokes a named agent from `db3/agents` using the app's configured
provider and registered tools. Set `agent`, `message` and any `context`
placeholders. Each workflow attempt creates a fresh conversation. The
runtime supplies `flowRunId` and owns the conversation identity. Values from
the workflow cannot choose a user or resume an unrelated conversation.

Omit `returns` for a `text` output. Otherwise declare output fields using
`string`, `number`, `boolean` or an array of lower-case words. The provider
receives a strict JSON schema and the runtime checks the final reply. Set
`exitOn` to a field with allowed words to use those words as named exits.
An invalid reply follows the queue retry policy and can take the step's
`error` edge after the final attempt.

The ordered `step.log` event links to the saved agent conversation and
records the known cost. Only the current leased attempt may publish events.
Use the Notes `note-triage.flow.json` example to see both the typed outputs
and the fall-back review branch.

[Shared runtime fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-flow-agent.mjs) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#run-an-agent-in-a-workflow) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#run-an-agent-in-a-workflow) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#run-an-agent-in-a-workflow)

## File-defined Notes agent

`db3/agents/note-review` contains version 1 `agent.json` and `instructions.md`.
The definition supplies model settings and names application-registered tools.
The host supplies values for `{{context.name}}` and the durable conversation's
actor and scope. File revisions hash the exact definition bytes, a zero byte
and the exact prompt bytes. A later read sees edits.

Editors and Git hosts can format the pair before saving it. TypeScript's
`agentFiles`, Go's `FormatAgentFiles` and Rust's `format_agent_files` return
the same tab-indented JSON, LF-normalized prompt and revision. Formatting
keeps context and tool order, omits empty optional metadata and ends a nonempty
prompt with one newline. The host saves both files together.

The shared fixture reads the same files, checks invalid definitions and renders
the same trusted context in each edition. It also compares formatted bytes and
revisions. The durable cases execute the actual
word-count tool with a simulated provider, apply the selected model and reasoning
effort, and read the saved conversation from disposable MariaDB.
[File agent cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/defined-agents-v1.json)

### Extend an agent in code

Give a code declaration its own name and optionally point it at a file agent.
Fields left unset inherit from the current file revision. Fixed instructions
replace the file prompt and support the same trusted context tokens. An
instruction builder receives the rendered file prompt and trusted context. A
tool selector receives the registered tools named by the file. An explicit
empty tool or context list replaces the inherited list.

The release catalogue shows the source path, revision and overridden fields
without running builders or selectors. Multiple declarations may independently
inherit from the same file. A missing source can appear in the catalogue with
an empty path and revision. Binding then reports the missing file.

`note-review` adds an app-owned reply rule and selects the word-count tool.
The simulated provider checks the final prompt, inherited model and reasoning,
and available tools. The runner executes the real tool and saves the exchange.
[Agent override cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/defined-agents-v1.json)

### Edit an agent

Create an agent with an absent expected revision. A replacement or removal
requires the revision of the existing pair. A stale revision or a competing
editor returns a conflict. Reload before retrying. A successful save preserves
other files in the agent folder.

Folder stores use the same exclusive edit guard. Reads and catalogues retain
the previous complete version until a replacement or removal commits. After
an interrupted edit, an editor with exclusive workspace access can restore that
version and release the guard. Recovery can be retried. Commit the agent's two
source files to Git. `db3/agents/.db3` holds the local recovery state.

The conformance suite exercises competing edits, an interrupted creation, an
interrupted replacement and an interrupted removal in each edition. A separate
case updates one checkout in turn from TypeScript, Go and Rust, recovers an
interrupted edit during the handoff and rejects a stale removal afterwards.
Run `node contracts/check-ai.mjs GO_CHECKOUT RUST_CHECKOUT --case ai.agent-definition-edits.v1`
to exercise the store APIs and shared revisions from source and fresh installs.
[Editor inputs](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/agent-edits-v1.json) · [Shared verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-agent-definition-edits.mjs)

### Register queued agent constructors

Register the constructor and model names in the web and worker roles. A send
saves the versioned constructor state with its admission. Reusing its key
with the same input returns the original receipt. Changed input or state
conflicts with the saved admission. A worker resolves registered references and
checks the saved actor, conversation and scope before calling the provider.
Unread steering keeps its state when it becomes a separate delivery.

In Go and Rust, apply the additive schema change and update workers before
the web role starts writing envelopes. Earlier rows still use the existing
worker registration.
[Notes fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-queued-state-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-queued-state.mjs)

### Run an agent from the console

Use `agents:run NAME --message TEXT` from the application directory.
`--context` accepts trusted JSON. The default actor and scope are both `console`.
The optional `--conversation ID` resumes the saved conversation for the same
actor, scope and agent. The command uses the app's provider and migrated database.

The NDJSON stream publishes `conversation.created` and `message.created` after
admission, then the initial `prompt.context`, tool events and text deltas. A
successful durable reply ends with `message.completed` and `run.completed`.
The terminal event identifies the saved run and includes its output and usage.
A refused or failed run exits nonzero and emits `run.error`. The console exposes
the selected conversation and prompt to the process operator.

The fixture runs all three launchers with separate MariaDB schemas and loopback
model endpoints. It checks the real word-count tool, holds the model response
open until a text delta reaches stdout, and resumes the conversation in a fresh
process. It also verifies that the saved-note assistant can load an owned
note and refuses another owner. Wrong conversation scope, malformed JSON and
unknown agents are rejected before contacting the model.
[Console run cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-agent-run-v1.json)

### Preview an agent request

Run `notes:handoff-preview OWNER NOTE` from a local Notes console with a
configured model and an owned saved note. The command prints the first
streaming OpenAI Responses request as JSON. It includes the selected model,
instructions, saved note and configured tool definitions. Use trusted context
when previewing an application agent. The output can contain private prompts.

Preparation ends before provider dispatch, tool callbacks, conversation
admission or billing. For a fresh conversation, earlier family summaries and
tools can come from authorized read-only lookups. The preview uses fresh text
input, with its ordinary request limits. A live native agent may choose a
different transport or streaming mode according to its configuration.

The Notes case prepares the same request twice, checks owner refusal and
measures provider calls, conversation records and wallet balance around the
preview. A live execution then sends equivalent model inputs and tool
definitions to a disposable provider.
[Shared process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Build an agent's model input

The builder receives the admitted message and ordered history once per
attempt. Add trusted system or user messages, replace history, or interleave
text and authorized images. Preview supplies a fresh message and empty history.
Workers append recovered tool items and steering. Native builders can retain
an opaque provider prefix with the supplied compaction flag.

In Notes, attach an image to a saved note and pass `--image=FILE_ID` to
`notes:handoff-preview OWNER NOTE` or `notes:handoff OWNER NOTE [QUEUE_KEY]`.
The worker uses the original note text and rechecks image access. The shared
case compares preview, live and recovered provider inputs. Only trusted
preview and live model calls receive inline bytes.
[Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Prepare a queued agent and approve its output

Preparation sees the authorized root after FIFO claim, including on a retry
with a saved provider result. Recheck app state there before provider work.
Approval runs after usage is recorded and before assistant success. Return
JSON references for the owner or refuse the result. Refusal retains usage.
Settlement retries reuse the saved result and its metadata. Key any writes
made during approval by root request ID to survive an interrupted checkpoint.

In Notes, `notes:handoff OWNER NOTE [QUEUE_KEY]` checks ownership and saves
the note ID and current title with the approved reply. The fixture checks
revocation, direct and queued approval, and recovery without replay.
[Notes process fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Observe a queued workspace agent

Open resources after claim and release them after every attempt. Observe tool
activity and steering committed to model input. Check the saved result before
acknowledging the job. Retries keep the root and reuse finalized output.

Set `DB3_NOTES_AGENT_ACTIVITY_DIR` to an existing private directory. Queue
the Notes workspace file assistant and steer it through its owned conversation.
Each attempt records activity and release in its own JSON Lines file.
[Notes lifecycle case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspace-agent.mjs)

### Edit workspace files with an agent

Set `DB3_NOTES_CODING_ROOT` to the authorized project and select a compatible
Responses model. Run `agents:run note-file-editor --message "Update release.md"`.
Edits use relative paths and check context. Plans show each step and status.

Set `DB3_NOTES_SHELL_RUNNER` to an absolute executable path to enable commands.
The runner takes one command argument, inherits `PATH` and owns isolation
and cleanup. The tool caps output and runs commands in order, continuing after
a nonzero exit and stopping on timeout. The console replays saved results.

#### Inspect workspace images

`view_image` reads PNG, JPEG, GIF or WebP in the workspace up to 20 MB.
It sends a first-frame WebP up to 2048 pixels per side and saves the path and
dimensions.
[Shared coding tool cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-coding-editor-v1.json) ·
[Console acceptance test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-coding-editor.mjs)

## Add your own AI key

Set `OPENAI_API_KEY` in the host's server environment. The Notes summary
uses `gpt-4.1-mini` by default and reads `OPENAI_MODEL` when set. Use
`OPENAI_BASE_URL` for a trusted Responses endpoint. Restart the web and
worker roles after changing their settings. Clients request a summary on a
note they own through `POST /api/notes/{id}/summarise`.

For a provider signed by a private certificate authority, give the host the
PEM CA bundle. TypeScript uses `NODE_EXTRA_CA_CERTS`. Go and Rust Notes use
`DB3_AI_CA_FILE`. Rust starts with simulated AI until you enable live mode.

The shared case opens Notes before enabling a key, checks TLS rejection
before the provider receives a request, and then checks the default model,
an explicit model and a replacement key across restarts. The previous saved
summary remains private to its owner.
[Provider fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-credentials-v1.json) · [Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-credentials.mjs)

## Configure AI provider failover

Configure the same ordered provider names on the Notes web and worker processes
with `AI_PROVIDER_CHAIN`. A missing chain defaults to OpenAI. Use
`AI_PROVIDER_DISABLED` to exclude an account from text selection.

| Provider | Credential and model variables | Text transport |
| --- | --- | --- |
| OpenAI | `OPENAI_API_KEY`, `OPENAI_MODEL` | Responses |
| OpenRouter | `OPENROUTER_API_KEY`, `OPENROUTER_MODEL` | Responses |
| Groq | `GROQ_API_KEY`, `GROQ_MODEL` | Chat Completions for agent turns |
| xAI | `XAI_API_KEY`, `XAI_MODEL` | Chat Completions for agent turns |
| DeepSeek | `DEEPSEEK_API_KEY`, `DEEPSEEK_MODEL` | Chat Completions for agent turns |

Each non-OpenAI provider needs its own key and an effective model from the
account defaults or a feature's selection. To use a trusted endpoint
override, set the provider's corresponding `*_BASE_URL`. Native Notes also
recognizes `DB3_AI_API_KEY`, `DB3_AI_MODEL` and `DB3_AI_BASE_URL` for the OpenAI
connection. The chain applies to text. Images and
embeddings use the configured OpenAI account. Agent document attachments and
saved compaction inputs stay on OpenAI. Use the default processing tier when
including a backup in a direct Responses chain.

The next eligible provider receives the current text request after an
availability, capacity or quota failure. Context-limit errors, invalid requests
and ordinary authentication failures stop dispatch. Once an assistant response
is visible or a provider has returned a tool call that the runtime accepts,
the current execution keeps that account.

The shared test checks provider-specific credentials and models, Chat
Completions exclusion for direct calls, transient HTTP 503 and 409 responses,
and terminal authentication and context-limit results. It reads each measured
attempt's provider and usage and runs a queued tool call and continuation on
the selected backup through a standalone worker. The fixture also starts a
host with OpenRouter as its only configured account.

The Chat account case verifies successful queued tool turns on Groq, xAI and
DeepSeek. The provider that accepts the tool call also receives its result.
After replacing the web process, Notes reads the saved replies and token
usage, including xAI's reported USD cost.

```sh
node --import tsx contracts/test-notes-provider-failover.mjs ../go ../rust
```

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-failover-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#configure-ai-provider-failover) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#configure-ai-provider-failover) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#configure-ai-provider-failover)

### Select providers for a call or agent

Application code can choose an account outside the host's default chain.
The provider must have configured credentials and be enabled on the host.
A model pinned to an account takes precedence over the call's OpenAI model
override and the account's default. A pinned model can make an otherwise
model-less account eligible. Routing an independent call leaves the host
default available to other requests.

Use the following server settings for the Notes summary and assistant.
The assistant selection applies to interactive and queued runs.

```sh
DB3_NOTES_SUMMARY_PROVIDERS='[{"provider":"openrouter","model":"your-summary-model"},{"provider":"openai","model":"your-backup-model"}]'
DB3_NOTES_ASSISTANT_PROVIDERS='[{"provider":"openrouter","model":"your-assistant-model"}]'
```

Omit a model to use its configured default, and keep provider names unique
when pinning models. An unset feature setting inherits `AI_PROVIDER_CHAIN`.
An explicit empty array selects OpenAI. Missing credentials and disabled
providers remain ineligible. Go and Rust Notes initialize the accounts named
by the host order or its feature selections.

The process test verifies provider eligibility, pinned text and structured
requests, the selected model in saved provider records, continuation with
the pinned assistant model in a separate worker, and the explicit OpenAI
reset. The HTTP request body accepts the note operation's input fields.
Provider choices come from the app's server configuration.

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-failover-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#select-providers-for-a-call-or-agent) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#select-providers-for-a-call-or-agent) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#select-providers-for-a-call-or-agent)

### Set a provider inactivity limit

The provider transport waits up to four minutes for response headers or the
next body chunk. Notes accepts `DB3_NOTES_AI_INACTIVITY_TIMEOUT_MS`.
Active streams can run longer. Explicit request deadlines, cancellation
and spending deadlines still apply.

Before a stream event, `ai_provider_inactivity_timeout` permits fallback
or queue retry. After an event, the run retains the failure code and stops
replay. The fixture checks silent headers, a silent open stream, a longer
active stream and the saved failure through the actual Notes worker.
[Notes provider test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

## Coordinate provider capacity

Run the Notes web and queue worker with the same MariaDB database and provider
account. TypeScript uses `AIRateLimiter` with the configured OpenAI adapter.
Go and Rust Notes enable learned limits when their processes share a
`DB3_AI_RATE_LIMIT_SCOPE` value for the provider account. Apply the edition's
AI schema before starting either role.

The initial request holds one reservation while the bucket has no request
observation. A separate worker defers its queued turn until that observation
arrives. Response headers can report remaining requests, model tokens and
project tokens with separate reset times. The latest blocking reset sets the
next eligible time. Partial observations leave other reported fields in place.

OpenAI image requests for `gpt-image-2` start with five requests and
100,000 estimated tokens per minute. The `gpt-image-2.5-flare` family starts
with 100 requests per minute. Model snapshots inherit their family's policy.
For a dimension with a local fallback, each provider response consumes that
capacity when it omits the remaining count. Reported counts take precedence.

Tracked calls save a private `rate_limit_snapshot` with the received quota
headers, observation time, and parsed counts and resets. Missing fields are
null. Responses without quota headers have a null snapshot, even when the
adapter used a local fallback. The snapshot uses the same fields for success
and failure and keeps unrelated headers out of the audit.

The fixture holds the first response before headers and then reports three
exhausted dimensions with different resets. A replacement worker resumes at the
latest reset with its retry budget intact. Notes also exhausts the image default
through its illustration route and checks that the exact partial headers on a
failed call survive in its own audit.

From the TypeScript checkout, run the process test with the disposable MariaDB
connection described above.

```sh
node --import tsx contracts/test-notes-provider-capacity.mjs ../go ../rust
```

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-capacity-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-capacity.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#coordinate-provider-capacity) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#coordinate-provider-capacity) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#coordinate-provider-capacity)

## Reserve provider budget

Each edition exposes an application hook before the selected account's JSON
HTTP request. The hook sees the actual endpoint, provider, model and request
body with available trusted user, scope and request attribution. It can deny
dispatch or return a hold with optional replacement JSON and a tighter
deadline. The connection owns the endpoint and credential. Multipart
document uploads use their separate path.

A hold settles once with the HTTP status and observed JSON, including
measured usage on a rejected provider response. Streams report the terminal
Responses object or the latest Chat usage event. A cancelled hold before
dispatch is confirmed unused by the adapter's explicit dispatch flag. Unknown transport outcomes, malformed JSON and
streams without a terminal marker retain their uncertainty. If settlement
fails, the application can reconcile the durable hold. The call keeps its
original provider response or error.

The shared transport cases cover direct text, structured Responses,
embeddings, images, streamed results, denial, cancellation and accounting
failure.

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/ai-provider-budget-v1.json) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#reserve-provider-budget) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#reserve-provider-budget) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#reserve-provider-budget)

### Budget Notes provider requests

Set `DB3_NOTES_AI_OUTPUT_BUDGET` on both the web and worker processes
after applying the Notes migration. The optional setting accepts a positive
integer up to 1,000,000,000. Each authenticated saved note has its own lifetime
allowance for text output from Responses and Chat Completions. Notes checks
current ownership while it reserves under the same note lock used for
settlement. It writes the reduced cap into the provider request, releases
unused allowance from measured responses and keeps ambiguous work reserved.
The allowance applies even when a direct summary opts out of conversation tracking.

An exhausted note returns HTTP 429 for direct requests. A refused worker
delivery ends with `provider_budget_denied`. The ledger stores hold IDs,
provider and model names, request correlation, token counts and outcome status.
`DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS` sets the provider window from 1
to 120 seconds and defaults to 120. The ledger records when a pending hold
becomes eligible for recovery, using the database clock. A pending hold
continues to reserve allowance after its deadline until the operator supplies
confirmed final usage from the provider.

Consult `notes_ai_output_holds` for the hold ID. The Notes console
reconciles `uncertain` holds and `pending` holds with an elapsed
`reconcile_after_ms`. It accepts an identical repeat and rejects a
conflicting count. A recovered pending hold blocks repeat provider dispatch
with the same saved turn ID. While a hold is pending, Notes also blocks
additional provider dispatch for that turn. A new turn can use the updated
allowance.

For a pending hold with a NULL `reconcile_after_ms`, confirm the old caller
has stopped processing the request and obtain its final provider output count.
Run `notes:provider-budget:recover-legacy HOLD_ID OUTPUT_TOKENS` through the
edition's Notes console. It records the count under the same admission lock,
accepts identical retries and fences the original turn after recovery. The
legacy command rejects holds with a recorded deadline. Retain the reservation
when final provider usage is unavailable.

The process fixture pauses a summary while a separate worker attempts to
reserve the same allowance. It verifies that a later worker runs two model
turns under the measured allowance, retains usage on HTTP refusal, and
reconciles an interrupted request after restarting the web process. A fresh
owner and note receive their own allowance. The fixture also terminates an
owned worker after provider dispatch, obtains a measurement from the
simulated provider and reconciles the expired hold. It expires the dead
worker's queue reservation in its disposable database so a replacement can
immediately demonstrate that the same turn cannot spend again. The example
exercises application accounting in output tokens. Customer wallets and
provider price schedules have their own contracts.

The legacy case reproduces an older caller's pending row after simulated
provider dispatch and worker exit. It checks separate command eligibility,
concurrent identical receipts, a conflicting count, worker replay and use of
the remaining allowance on a later turn.

Set `DB3_TEST_RUST_PREVIOUS_BUDGET_BINARY` to a local Notes 0.1.3 or 0.1.4
executable to include the Rust expansion check. The fixture applies 0.1.5
while the previous web process runs and reuses the saved note and session.
With the 0.1.4 executable it also saves a measured hold before migration and
checks that the new process counts that usage against the note's allowance.

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-budget-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-budget.mjs) ·
[TypeScript](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#budget-notes-provider-requests) ·
[Go](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#budget-notes-provider-requests) ·
[Rust](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#budget-notes-provider-requests)

## Spend AI credits

Migrate Notes and run `notes:credits FILE` through the edition's console. The
file contains one trusted wallet operation. The owner pays for work. The
optional wallet partitions an owner's credits, and `bucket` selects the
credit rate in `db3/billing.json`.

```json
{"op":"grant","ownerId":"owner","wallet":"note:example","bucket":"ai","key":"starter:example","source":"trial","credits":25}
```

Use `balance` and `can-start` with the same scope. A grant can have
`expiresAt`. Reserve credits with `hold`, a unique work `key`, `credits`
and `until`. A successful replacement changes the reservation for that key.
Use `release` with the trusted key when the work does not proceed.

For completed work, use `settle` with the same scope and key, a `source`,
and either the cumulative credit `total` or measured `costMinor`. Its
receipt contains `spent` and `balance` with available, extra, held and owed
credits. A retry spends only the increase and releases any matching hold.
For a fixed charge, use `spend` with `credits`. Use `spend-for-admission`
to check billing standing before a new charge. Set `overdraw` for completed
work. New grants pay older debt first. Spends take soonest-expiring
credits first. A `refund` restores the original grants once, subject to their
expiry. A key belongs to its first wallet.

The fixture runs separate consoles, races holds and spends, and forces a
failed debit after allocation.
The operator commands accept an explicit `at` for repeatable clock cases.
[Versioned wallet fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-credits-v1.json) ·
[Wallet console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-credits.mjs) · [Provider receipt test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Refill a monthly allowance

Send a `set-allowance` operation with the wallet and an `allowance` object.
Set `credits` to a positive amount. The default period is a UTC calendar
month. An RFC 3339 `anchor` sets the renewal day and time. A day beyond the
end of a month falls on that month's last day. Each subsequent renewal counts
from the original anchor. Set `firstPeriod` to `prorated` to grant only the
remaining share of the first period, rounded down.

```json
{"op":"set-allowance","ownerId":"owner","wallet":"website:42","bucket":"ai","allowance":{"credits":300,"anchor":"2026-10-31T00:00:00Z","firstPeriod":"prorated"}}
```

The first wallet operation in a period issues its allowance. The balance
reports an unspent grant in `monthly` with `credits`, `left` and `endsAt`.
The period receipt prevents a second refill after spending, cancellation,
restart or concurrent access. `pause-allowance` and `end-allowance` keep
issued credits until expiry. `resume-allowance` prorates the current period
if it still needs a grant. New grants first repay any outstanding debt.
[Shared allowance cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-allowances-v1.json) · [Console test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-allowances.mjs)

### Refill a wallet automatically

Save a default card and collect the owner's opt-in for automatic pack
purchases. Configure `credits.<bucket>.autoTopUp.below` in
`db3/billing.json`. Notes uses a threshold of 10 and the `notes-20` pack.
Select the pack for the authorized wallet after migrating Notes.
[Stripe saved payment methods](https://docs.stripe.com/payments/save-and-reuse)

```jsonc
// Enable
{"op":"set-auto-top-up","ownerId":"owner","wallet":"note:example","bucket":"ai","pack":"notes-20"}
// List this owner's selections
{"op":"auto-top-ups","ownerId":"owner"}
// Disable
{"op":"set-auto-top-up","ownerId":"owner","wallet":"note:example","bucket":"ai","pack":null}
```

Use the [Stripe configuration](#open-stripe-billing) on the Notes console,
web and worker roles that settle credits. Spending, a positive settlement
and a refused hold can trigger a refill below the threshold. A refused hold
includes a refill indication when payment is pending or has arrived.

Concurrent requests reuse a pending pack. A later low-balance debit can
resume a refill after a lost response. A replay of the triggering operation
reuses its purchase receipt. Credits arrive after confirmed payment. The
purchase history includes the hosted payment link while authentication is
pending.
[Shared top-up test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-auto-top-ups.mjs) · [Saved-card purchases](#buy-a-pack-with-a-saved-card)

### Charge a queued agent run

Run the Notes migration, then set `DB3_NOTES_AI_CREDITS=1` on the web and
worker roles. A saved note's owner pays from wallet `note:<id>` in bucket
`ai`. Supply a grant or allowance through the operator console before
submitting. Drain existing jobs before changing billing settings.

A new turn with an empty wallet returns HTTP 402 and `ai_credits_exhausted`.
Repeat an accepted submission key to get the same receipt, even after
spending the last credit. The worker converts the saved known provider
subtotal using `db3/billing.json` and settles `ai-run:<request-id>`. Expiring
credits fund that debit before packs.

Set `DB3_NOTES_AI_MAX_CREDITS_PER_RUN` to a positive credit limit. Zero uses
the wallet balance. Before each managed HTTP call the worker holds saved
usage plus the next quoted cost under the run's receipt. It can lower the
provider's output-token ceiling to fit. A refused wallet hold ends the
turn with `credits_exhausted`. A reached run limit ends it with
`ai_allowance_exceeded`. Both settle any measured cost so far. The hold
expires after an hour or ends through settlement. An app-supplied HTTP
provider budget takes precedence.

The same receipt settles measured work when a run fails or an owner stops
it. The wallet releases the remaining reservation when it settles the run.
Go and Rust keep failed debits eligible on the original delivery. A
replacement worker uses the persisted outcome and provider measurements,
including after the final worker lease expires.

The fixture races two workers on the last credit, checks the outgoing token
ceiling and settles the first call when a tool follow-up hits the limit.
It also checks charges after context-limit failure and Stop, and forces native
retry after a wallet write failure or a worker exit.
[Worker and wallet fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Charge a direct agent run

With `DB3_NOTES_AI_CREDITS=1`, `POST /api/notes/{id}/conversation` uses the
same wallet as a queued question. Initial refusal returns HTTP 402 with
`ai_credits_exhausted` before admission. If the wallet cannot fund a later
provider call, the run returns HTTP 402 with `credits_exhausted`. Hitting the
per-run limit returns HTTP 429 with `ai_allowance_exceeded`. The receipt
settles measured usage after completion, failure or Stop.

A paid reply includes `creditCost` in whole credits. If settlement fails after
the result is saved, the reply still returns the answer. An operator can
read the saved subtotal and settle the same `ai-run:<request-id>` receipt
through `notes:credits`. The fixture checks a direct hold against queue
admission, an outgoing token ceiling, Stop and recovery from a failed debit.
[Direct and queued credit fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Charge provider calls made by tools

With Notes AI credits enabled, ask the assistant to use `summarise_saved_note`.
The tool takes no arguments. It reads the note again using the saved actor and
scope, then runs a tracked text request through the configured summary provider.
Its prompt and response have their own audit trail under the parent run.
Retain the tool's execution context when calling the framework's AI service.

The parent usage endpoint totals the calls that picked the tool, generated the
summary and produced the final answer. The `ai-run:<request-id>` receipt covers
all three calls. A different user cannot read the run's usage. If a worker stops
before saving the paid tool's output, its recovery policy must use a saved result
or report an interrupted tool. Running the generation again could incur a new charge.

The three-edition fixture checks exact tokens and provider cost, the separate
owned transcript, one debit in the note wallet and a capped follow-up call.
Both HTTP and queue entry points exercise the same case.
[Paid tool fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Finish cleanup with an empty wallet

The application can designate a trusted agent to finish work after its wallet
runs out. The exception skips the positive balance check and the built-in
provider holds and credit ceiling. Custom provider budgets and the agent's
own limits still apply. Settle measured usage on the usual `ai-run:<request-id>`
receipt. An unpaid amount becomes debt and later grants repay it first.

With Notes AI credits enabled, run `notes:handoff OWNER NOTE [QUEUE_KEY]` from
the host console. Give the saved owner's ID and note ID. The `NoteHandoff`
agent prepares one bounded text answer from that note. The optional key
submits a durable job. Repeat the same key and input to get the original
receipt. Ordinary HTTP turns keep their prepaid admission checks.

The shared fixture runs direct and queued handoffs from an unfunded wallet,
reads the balance while the provider call is active and reconciles both saved
charges with a later grant. It also checks owner refusal and queue replay.
[Handoff credit fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

### Check the account allowance

Set `DB3_NOTES_AI_ACCOUNT_ALLOWANCE=1` on the web and worker roles to use
the owner-wide `notes-ai` wallet in bucket `ai`. Pass a grant file to
`notes:credits`. Use the note owner's ID and a unique grant key.

```json
{ "op": "grant", "ownerId": "OWNER", "wallet": "notes-ai", "bucket": "ai", "credits": 5, "key": "GRANT_ID", "source": "operator" }
```

A saved direct summary consumes one credit before provider dispatch. The
logical request ID supplies the `ai-request:<request-id>` debit key, so an
alternate provider uses the original charge. A priced summary requires a
saved AI request.

Other authenticated calls check the account balance and standing. Later
turns on an approved agent route reuse that approval. A new route, separate
generation or worker delivery checks eligibility again. Direct allowance
refusals return HTTP 429 with `ai_allowance_exceeded`.

A suspended account cannot admit new work with a funded wallet. The
`spend-for-admission` operation checks standing in the same transaction as
the debit. It reuses a matching receipt when the same approved request
switches providers. An account in good standing with complimentary billing
can use an empty wallet. Settlement records the cost of completed work and
releases its hold, including after the account becomes suspended.

Notes also applies account standing to ordinary per-note AI credits, which
return HTTP 402 with `ai_credits_exhausted` for declined new submissions.
The shared fixtures cover provider fallback, a queued turn refused after a
dispute, and a running call that settles after the account hold.
[Account allowance fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-provider-failover.mjs)

## Track direct AI conversations

`POST /api/notes/{id}/summarise` runs a direct call against the saved note
owned by the viewer. A bodyless request returns `text`. Send
`{ "format": "structured" }` to get `data` with a string `summary` and a
string array `nextSteps`. Configure a Responses-compatible provider. The
framework validates structured results locally before returning them.

The response includes `aiRequestId`, the matching `aiResponseId` and
`conversationId`. Pass `conversationId` in a later POST to group another
call with the same owned note and feature. The provider receives the
current instructions and note with `store: false` and a 400-token ceiling.
The saved transcript groups independent calls. Use the Notes assistant
conversation when the model needs earlier messages as context.

Discover summaries saved under the note's scope with `GET /api/notes/{id}/summaries`.
Read recent user and assistant messages with
`GET /api/notes/{id}/summaries/{conversationId}`. The app matches the
viewer, saved note and feature before either reading or adding to that
transcript. With `saveAiResponse: false`, all three IDs are null and the
app adds no request or conversation history for that call.

A failed provider call retains the submitted prompt and failed audit
without adding an assistant message. If the provider completes but its
structured answer fails local validation, the endpoint returns a failure
and the audit retains the completed provider response and reported usage.

The shared process test covers both formats, exact provider inputs,
ownership, opt-out, two failure modes, and history after web replacement.

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-generation-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-generation.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#track-direct-ai-conversations) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#track-direct-ai-conversations) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#track-direct-ai-conversations)

## Give an agent a scoped app route

Install Workspace Notes and activate it for a development workspace. Set
`DB3_NOTES_MCP_WORKSPACE` to that workspace's ID for the web role. The Notes
MCP endpoint at `/api/note-workspaces/mcp` accepts an authorized bearer
session for the workspace owner. Discover `memo` and `put_memo` through
`tools/list`.

Framework tool selection defaults to read actions. The Notes example
explicitly offers a private read and a reversible change. The host fixes
the `organization` parameter and checks current ownership. Tool calls
enforce the same activation and memo input rules as HTTP. A refused write
returns a tool error and preserves the stored memo. Web request logs keep
the route and status and omit the memo exchange.

To use the same routes inside Notes, submit an authenticated question to
`POST /api/note-workspaces/{organization}/memo-assistant/queue`. Read the
receipt at `GET /api/note-workspaces/{organization}/memo-assistant/{conversationId}/runs/{requestId}`.
The worker binds identity and workspace from the saved run. It sends the
same tool schemas to the model and delivers the route's response or public
refusal as text. Each call checks current ownership and activation. The
in-app assistant works without the MCP endpoint enabled.

[Notes API and tool test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-route-tools.mjs) ·
[Queued agent test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-agent-routes.mjs) ·
[App route reference](#describe-an-app-api)

## Use agent skills

A skill is a folder with a `SKILL.md` containing `name` and `description`
frontmatter. Add text references alongside it. The name must match the folder.
The description can be plain, quoted or folded and is limited to 1,024 UTF-16
units. More specific lists replace earlier skills with the same name.

Give an agent the merged selection from trusted application code. The
initial instructions list the selected names and descriptions. For skills
with text files, `skill_open` accepts `name` and `file`. A null file reads
`SKILL.md`. A relative reference opens the corresponding text entry from
the selected skill. Workspace-backed skills list their paths for agents
with an app-owned reader.

For Notes, set the same comma-separated list on the web and worker roles.

```sh
DB3_NOTES_ASSISTANT_SKILLS=design-direction,forms
```

The skill fixture checks parsing, precedence and file access. The Notes
process test opens the guide and a reference through the normal model
tool loop in a direct turn and a separate worker. It also checks refusal
for an unlisted skill and verifies the assistant starts without the tool
when the setting is empty.

[Shared skill cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/agent-skills-v1.json) · [Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-past-conversations.mjs)

### Prepare a coding workspace

Use the application's existing workspace runner. Discovery starts in
`.agents/skills` relative to the checkout. Each manifest can contribute a
path-backed skill or a reported authoring problem. A missing directory
returns an empty catalogue. Discovery reads the first 4,000 bytes of each
manifest and detects truncated runner output.

Install selected files into a dedicated absolute cache outside the checkout.
Keep its parent under the workspace host's control. A matching revision
reuses the existing cache. The revision is shared across editions and depends
on sorted skill names, sorted file paths and exact UTF-8 bytes. The runner
stages a new snapshot before publishing it, removes superseded files, and
returns path-backed descriptors. Skill files are read-only and files under
`scripts/` are executable. Supply the application's authorized file reader
to use the returned paths. After a hard interruption during publication,
stop other installers for that cache before calling recovery.

The TypeScript skill folders and `workspace-skills.sh` own the shared
catalogue and workspace commands. Run `npm run skills:build`, then
`node --import tsx contracts/sync-agent-skills.mjs ../go ../rust` from the
TypeScript checkout after editing either. The conformance gate checks the
generated bytes and runs the same workspace cases in each edition.
Run `--case ai.workspace-skills.v1` with the AI gate to check the same
operations from fresh packages. [Shared workspace cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/workspace-skills-v1.json) · [Package test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-workspace-skills.mjs)

## Search saved AI conversations

Call `GET /api/notes/{id}/summaries` with the owner session. `search` matches
up to eight literal words across titles and summaries. `exclude` skips one
conversation. Set `limit` from 1 to 50. Use the last item's `cursor` as
`before` to continue the newest-first list, including equal timestamps.
Conversations with no update timestamp use their creation time.

Read saved text with `GET /api/notes/{id}/summaries/{conversationId}?limit=10`.
Set `limit` from 1 to 60. Each page orders user and assistant messages from
oldest to newest. Pass `older` as `before` for the previous page. A null `older`
marks the start of the transcript. Both routes read saved data without a model call.

In your app, select a family by scope, owner or shared ownership, agent names
and exact metadata. Missing metadata keys match null. Grant transcript access
in the host's reader policy before returning descriptions or message text.
Individual reader decisions can shorten a result page.
[Shared Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-generation.mjs)

## Use earlier conversations in an agent

Set `DB3_NOTES_PAST_CONVERSATIONS` to a count from 0 to 50 on the web and
worker roles. Zero, the default, disables the feature. An enabled Notes
assistant gets a list of earlier conversations about the same saved note.
In other apps, use trusted owner, scope, related agent names and metadata to
define the conversation family. The model sees summaries as source material.

`conversations_search` takes `query` and `before`. Use an empty query for
recent conversations and null `before` for the first page. `conversation_read`
takes `id` and a nullable `before` sequence. It returns saved user and assistant
text with an `older` cursor. Both tools exclude the current conversation and
recheck the selected family. They refuse an unrelated conversation ID.

After a successful direct or queued turn, a separate structured provider call
summarizes recent text and stores a title, summary and one complete icon.
A custom title is preserved. Summary calls skip conversation tracking, and
summary failure leaves the recorded agent result available to readers.
[Shared Notes process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-past-conversations.mjs) ·
[Versioned fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-past-conversations-v1.json)

## Generate embeddings and illustrations

Configure the Notes AI provider and set `DB3_NOTES_EMBEDDING_MODEL` and
`DB3_NOTES_IMAGE_MODEL` for the operations you want to enable. The server chooses
the models and takes input from a saved note owned by the authenticated viewer.

`POST /api/notes/{id}/embedding` accepts `{}` or `{ "retainResult": true }`
and returns `requestId`, `model` and `vector`. The default audit retains usage
and vector dimensions. Opt into vector retention to recover the response from
`GET /api/notes/{id}/embedding/{requestId}`. Recovery uses the exact original
title and body, the configured model, and the original owner and note scope.
Reading a retained vector makes no provider call.

`POST /api/notes/{id}/illustration` returns `requestId`, `model` and the
private `attachment` metadata. A storage callback adopts verified PNG bytes
through the same library and disk binding as ordinary Notes attachments.
Read the saved image from `GET /api/notes/{id}/attachments/{fileId}`. The AI
request audit retains provider usage and the attachment reference.

The shared test checks provider wire input, compact and retained records,
private access, attachment bytes and successful recovery after web replacement.
Editing the source text or changing the model makes the previous vector
ineligible. An ordinary provider capacity rejection returns HTTP 429. Invalid
vectors and URL-only image responses fail before a result or attachment is returned.

```sh
node --import tsx contracts/test-notes-generation.mjs ../go ../rust
```

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-generation-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-generation.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#generate-embeddings-and-illustrations) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#generate-embeddings-and-illustrations) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#generate-embeddings-and-illustrations)

## Prepare embedding passages

Each edition prepares the same passages with the pinned cl100k_base vocabulary.
Documents that fit stay whole. Larger ones split at a heading, paragraph,
sentence, or whitespace boundary when possible. A passage reports its exact
source text, zero-based index, heading ancestry, complete provider input and
token count. Its start and exclusive end are UTF-16 offsets into the source.
Supplementary Unicode characters stay whole through raw window limits and
token probes. [OpenAI vocabulary definition](https://github.com/openai/tiktoken/blob/main/tiktoken_ext/openai_public.py)

`POST /api/notes/{id}/embedding-passages` accepts optional `maxTokens` and
`overlapTokens`. The complete input ceiling defaults to 8,000 and supports
64 through 8,191 tokens. Default overlap is the lesser of 128 and one eighth
of the ceiling. Set it to zero for disjoint passages. Notes supplies the saved
title as context and uses the saved body for the source ranges.

With just these options the route returns `passages` locally. With a
`passageIndex` it generates one embedding and returns `passage` and `embedding`.
Pass `retainResult: true` when generating to enable recovery. To recover,
submit the same passage selection and the returned `requestId` with the same
token options. The owner, note, model and complete provider input must match.
Recovery returns the stored vector without another provider call.

The portable fixture covers Markdown fences, heading ancestry, Unicode and
whitespace classes, the raw window, and token budget and overlap bounds.
The shared Notes process test previews the entire passage list, checks the
exact input sent for one selected passage, and recovers its vector after web
replacement. A different selection or edited input prevents recovery.

Regenerate both embedded native vocabularies and the oracle fixture after an
intentional tokenizer upgrade. Edition verification checks them against the
installed TypeScript tokenizer. Native builds read the files in their own
checkout. [Vocabulary license](https://github.com/openai/tiktoken/blob/main/LICENSE)

```sh
node contracts/generate-cl100k.mjs ../go ../rust --write
node --import tsx contracts/generate-embedding-passages.mjs --write
```

[Shared passage fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/embedding-passages-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-generation.mjs) ·
[TypeScript setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#prepare-embedding-passages) ·
[Go setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#prepare-embedding-passages) ·
[Rust setup](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#prepare-embedding-passages)

## Find related notes

Use a MariaDB server with native VECTOR support and run the edition's Notes
migrations. Configure an embedding model that returns 1,536 finite
components. Generate a saved whole-note embedding by sending
`{"retainResult":true}` to `POST /api/notes/{id}/embedding`.

Send `{"requestId":"..."}` to `POST /api/notes/{id}/embedding-index` using
the signed-in owner's session. A successful write returns HTTP 204. The
receipt must belong to the same owner, note, current text and configured model.
Only a nonzero vector of the configured size can enter the index.

Send a retained receipt to `POST /api/notes/{id}/related` to find other
indexed notes for the same owner and model. Optional `limit` accepts 1 through
20 and defaults to 10. Optional `maxDistance` accepts 0 through 2. The response
contains `notes`, each with `id`, `title` and cosine `distance`, ordered by
increasing distance and then ID. The cutoff includes matches at its boundary.
Use zero for exact cosine matches. The database checks the current source hash
before ranking and limiting. Editing a note removes its stale match until
its new text is indexed. Deleting a note also deletes the index entry.

Indexing and search use the retained vector and make zero additional provider
requests. General vector queries in all three editions support a named
distance projection, an inclusive cutoff and optional distance ordering.
MariaDB is the shared backend for this contract.
[Notes vectors](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-generation-v1.json) · [Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-generation.mjs)

## Write and open a versioned workspace file

With a signed-in session, create a workspace using `POST /api/note-workspaces`.
Send `{"path":"reports/brief.md","content":"# Launch brief"}` to
`POST /api/note-workspaces/{workspace}/files` using the configured Origin.
The first write returns HTTP 201 and `created: true`. Writing the same path
returns HTTP 200 and a fresh immutable `file.version`. The item ID and
`view:file/{item}` link stay the same.

`GET /api/note-workspaces/{workspace}/files` lists up to 200 current items,
most recently changed first. Each item includes `id`, `path`, `link`,
`version`, `type`, the byte `size` and ISO 8601 `updatedAt`.
The item endpoint appends `/{item}` and accepts `?version={version}`
for a pinned download. In Markdown a pinned target is
`[First draft](view:file/{item}@{version})`. Resolve each view against
the current workspace owner and check the selected revision's item.
The Notes response streams bytes as a private, non-cacheable attachment,
including HTML and SVG.

Writes accept Markdown, HTML, SVG, Mermaid, CSV, JSON and plain text. Paths
are relative to the workspace library. Repeated and backslash separators
normalize to forward slashes. Parent segments, controls, names without a
supported extension are rejected. Folder path conflicts return HTTP 409. The file body is
limited to one million UTF-16 code units. `DELETE` on an item releases its
path and hides every revision in one database commit. Storage cleanup
follows the commit. If cleanup fails, repeat `DELETE` with the original item
ID. Writes at the released path create a new item and link independently.

The release suite runs the same processes against disposable MariaDB. It
checks stable links, concurrent writes, old bytes after restart, invalid
writes, configured disk selection, and sibling and account isolation. It
verifies removal of bytes and metadata, and access after a workspace changes
owner in an account merge. The queued workspace test interrupts local disk
cleanup, verifies the old link and pinned downloads are closed, and writes
at the same path from a separate worker. Retrying cleanup by the original
ID removes the old object and leaves the replacement's bytes available.

[View link cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/view-links-v1.json) ·
[Workspace file cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/workspace-files-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspaces.mjs) ·
[TypeScript guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#write-and-open-a-versioned-workspace-file) ·
[Go guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#write-and-open-a-versioned-workspace-file) ·
[Rust guide](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#write-and-open-a-versioned-workspace-file)

### Write files from a queued workspace agent

With the workspace owner's session, send
`{"message":"Write a release brief and share its link."}` to
`POST /api/note-workspaces/{workspace}/file-assistant/queue`.
The response is HTTP 202 with `conversationId`, `requestId` and `jobId`.
Open `/api/note-workspaces/{workspace}/file-assistant/{conversationId}/runs/{requestId}`
for the saved result. Use the same `conversationId` to ask for a revision.
The worker checks current workspace ownership before exposing files to the
provider, and each tool resolves that same authorized library.

| Tool | Result |
| --- | --- |
| `file_write` | Stores private text at `path` and returns its stable `link`, new `version` and `created` flag. One write accepts up to 1,000,000 UTF-16 code units. |
| `file_read` | Accepts a path or item ID and a nullable `version`. Returns the selected file's `text`, MIME `type`, `version` and `truncated` flag. It decodes bounded UTF-8, consumes a leading byte order mark and keeps whole Unicode characters within 200,000 UTF-16 code units. |
| `file_list` | Returns up to 200 recent files with each path, stable link, MIME type and update time. |
| `file_delete` | Removes the file and its saved versions when the person requests deletion. |

The file list exposes the current revision's `conversation` and `run` in
`writtenBy`. The loopback test checks attribution, Unicode, maximum writes,
sibling scope isolation and private bytes after a web restart.

The web process and the agent worker publish to the same stable item even
when both create a draft at the same path. The database commits the version
association, current pointer and write receipt together after storage finishes.
A replacement worker restores the original link, version and `created` flag
from the admitted call's receipt, even if a newer draft is current.

The test overlaps both writers, rejects one tool-result insert after storage
commits and confirms recovery of the pinned result after a later web edit.

[Shared agent fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-workspace-agent-v1.json) ·
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspace-agent.mjs)

### Generate an image in a workspace

With `DB3_NOTES_WORKSPACE_IMAGE_TOOL=1`, the Notes workspace assistant adds
the OpenAI Responses image generation tool. Configure the same OpenAI
account on web and queue workers. `DB3_NOTES_IMAGE_MODEL` can select the
image model. The Notes tool allows one hosted action per response and
requests a low-quality 1024 × 1024 PNG. [OpenAI image generation guide](https://developers.openai.com/api/docs/guides/image-generation)

Ask the workspace agent for an illustration. The owner gets a private
PNG version under `/generated` with the originating conversation and run.
The worker saves the file link and metadata before dispatching application
tools from the same model response. A replacement worker reopens the saved
image for the original account and model when resuming an interrupted local
tool call.

| Edition | Application API |
| --- | --- |
| TypeScript | Register `imageGenerationTool(options)` and use `fileViewKind({ library, storeHostedImages: true })`. |
| Go | Set `Agent.ImageGeneration` and bind `StoreHostedImage` and `LoadHostedImage` to the scoped `FileViewKind`. |
| Rust | Register `HostedTool::ImageGeneration` and use `with_hosted_image_store` and `with_hosted_image_loader` with the scoped file view. |

The worker validates raster signatures and caps each decoded image at 8 MiB.
The workspace, run and provider call identify the version receipt. Usage
keeps the known cost when the provider's image charge is unspecified.
The local fixture checks private retrieval, duplicate admission, invalid
output, exact file recovery and refusal after a provider account change.

```sh
node --import tsx contracts/test-notes-workspace-agent.mjs ../go ../rust --hosted-image
```

## Run a browser computer check

The browser-check agent uses the OpenAI Responses computer tool. The app supplies
one isolated browser with an original viewport. The model asks for a screenshot,
then issues ordered browser actions. The app returns an updated PNG as a
`computer_call_output` for the exact call ID. The current tool uses an actions
array. The preview model uses a single action and declares the viewport with the
tool. [OpenAI computer-use guide](https://developers.openai.com/api/docs/guides/tools-computer-use)

| Edition | Agent API |
| --- | --- |
| TypeScript | Bind `computerTool({ computer, name: 'computer', onSafetyCheck })` to an app-owned `Computer`. |
| Go | Set `Agent.Computer` to an `ai.ComputerTool` with a `ComputerDriver`. |
| Rust | Call `Agent::with_computer` with a `ComputerTool` and `ComputerDriver`. |

The driver controls which page can be viewed and which browser actions are
allowed. Refuse provider-requested checks before sending input unless the app
has an explicit approval. With TypeScript's SDK hook, throw to stop the run.
Keep screenshot data in the active provider exchange and keep any review
captures in application-owned storage. A browser session belongs to one run.
Check the observed page independently of the model's text.

Start any local Notes edition with its usual configuration. Install the existing
Playwright Chromium tooling for the TypeScript starter. From that starter, run
the browser launcher with a loopback sign-in page and a synthetic address. It
owns and closes the browser, and the browser has access only to the page origin.
The agent reads the configured OpenAI model and key from its host.

```sh
npm run notes:browser-check -- 'http://127.0.0.1:3000/#login' \
	'Type visual-fixture@example.test in the Email field without submitting.'
```

To use a native agent, append `-- /path/to/db3-notes notes:browser-check` or
`-- /path/to/db3-demo notes:browser-check` to that command. The launcher passes
the prompt and runs the browser adapter on its private process pipes.

The shared test runs a local model fixture against each edition's private Notes
assistant. It checks draft text, call pairing and screenshot dimensions. A
pending safety check or out-of-viewport batch leaves the message field empty.
Use `--case ai.browser-computer.v1` with the AI compatibility gate to run the
same check on fresh packages.
[Process test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-computer.mjs)

## Build a defensive security review agent

Select an authorized revision and prepare a report with file paths, findings
and expected controls. Redact sensitive values before attaching the
UTF-8 text to a private note. Review expects up to 32,000 UTF-16 code units.
From the signed-in Notes origin, send POST with an empty body to
`/api/notes/{id}/attachments/{fileId}/security-review`.

The app verifies the live session, note owner and attachment association.
The agent receives one tool, `read_review_report`, with an empty object input.
It returns the selected snapshot. Evidence text is untrusted. The model
suggests mitigations and defensive checks for the maintainer to verify.
A response before the model reads the report fails the review.

The receipt contains `attachmentId`, `reportSha256`, `conversationId`,
`requestId` and `text`. The saved conversation records the attachment and
hash of its original bytes. Configure a provider that supports tools. The
app supplies provider and billing policies. Missing or foreign attachments
fail before model use.

Run the shared conformance case with disposable loopback MariaDB in
`DB3_TEST_DATABASE_URL`. The test serves its own simulated model endpoints.

```sh
node contracts/test-notes-security-review.mjs ../go ../rust
```

[Shared input fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-security-review-v1.json) ·
[TypeScript Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/apps/starter/README.md#build-a-defensive-security-review-agent) ·
[Go Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/../go/README.md#build-a-defensive-security-review-agent) ·
[Rust Notes](https://github.com/db3ai/framework/blob/framework-v0.2.0/../rust/docs/EDITION.md#build-a-defensive-security-review-agent)

## Notes AI conversation

Sign in, save a note and send a question to the note's conversation endpoint.
Use the API origin in `NOTES_ORIGIN`, the matching browser origin in
`NOTES_BROWSER_ORIGIN` and the signed-in session cookie in `NOTES_COOKIE`.

```sh
curl --request POST "$NOTES_ORIGIN/api/notes/$NOTE_ID/conversation" \
	--cookie "$NOTES_COOKIE" --header "Origin: $NOTES_BROWSER_ORIGIN" \
	--header 'Content-Type: application/json' \
	--data '{"message":"What belongs on the checklist?"}'
```

The reply has `conversationId`, the accepted turn's `requestId` and `text`. Include the returned
`conversationId` with a follow-up `message`. Fetch
`GET /api/notes/{noteId}/conversation/{conversationId}` to read recent user and
assistant messages in order. The signed-in user and saved note determine the
scope of both operations. Looking up a conversation through a different
note or another account returns HTTP 404.

The three-edition fixture retains an accepted question when the provider
refuses it. After a host restart, the provider sees the earlier answer and
the failed question. History then shows the successful follow-up as the
next exchange. These cases use simulated provider replies and independent
MariaDB stores.
[Conversation cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-conversations.json)

### Use hosted web search

Set `DB3_NOTES_WEB_SEARCH_MAX_CALLS` to an integer from 1 through 8 in the
web and worker processes. Leaving it blank disables the capability. The
assistant selects a Responses-capable provider from its configured order
and asks that provider for its actual search actions and source metadata.
Use the saved conversation snapshot to read the provider's URL citations.

The pinned catalog assigns a fee to each unique terminal web search action,
including failed searches. Opening a page or finding text within it does not
add a search fee. The usage summary includes the known fees even when the
model charge is unknown. Provider-reported bills remain authoritative.
Older records continue to contribute their stored complete costs.

The shared case simulates a successful search, a page open and a failed
search. A separate worker completes the Notes turn and the replacement web
process reads the citation, the receipts and the full or partial cost.

When a paid response contains search receipts and a pending application tool
call, the worker saves the receipts and observed spend before running that
tool. A replacement worker continues with the original Responses connection,
credentials and model. The application tool still checks the note owner's
scope during recovery. If the selected connection changes or becomes
unavailable, that delivery stops before another provider request and keeps
the observed cost.

The fixture kills a separate worker while a saved note read is pending. It
verifies that a replacement completes the turn with the original receipts,
one additional model call, and the original and follow-up charges. A second
case replaces the credentials and verifies that the run stops with only the
initial provider call and its charge. Both cases read saved state through a
restarted web process.
[Hosted search cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-failover-v1.json)

### Search a reference file collection

Add the provider's file-search tool to a Responses agent with vector stores
authorized for the acting user. Notes selects a shared reference corpus from
`DB3_NOTES_FILE_SEARCH_STORE`. Set it on web and worker roles for the same
configured OpenAI account. Use files every Notes user is allowed to read.
Save a note and ask its assistant to compare it with the reference corpus.

Notes asks for up to three matches and two hosted actions per response.
Apps can control the search result limit, attribute filter, ranking options
and whether to request result text. Notes keeps the queries and file citations.
Saved citations carry the provider file ID, title and annotation index. The
assistant displays the filenames as sources.
[OpenAI file search guide](https://developers.openai.com/api/docs/guides/tools-file-search)

When both file and web search are enabled, the smaller call limit applies to
their combined actions. The shared price catalogue charges each unique
terminal file search receipt once. A replacement worker can resume with the
saved receipt and the original provider credentials and model. A credential
change stops recovery and keeps the initial charge.
[OpenAI tool pricing](https://developers.openai.com/api/docs/pricing#built-in-tools)

Run the Notes case against disposable MariaDB and simulated providers.

```sh
node --import tsx contracts/test-notes-provider-failover.mjs ../go ../rust --file-search
```

[Shared provider fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-failover-v1.json)

### Inspect AI usage

With the note owner's session, read
`GET /api/notes/{noteId}/conversation/{conversationId}/runs/{requestId}/usage`
for a direct or queued turn. Use its original `requestId`. The response
includes observed provider requests, input, output, cached, cache-write
and reasoning token subtotals, plus `knownCostUSD`, `completeCostUSD`
and `unpricedRequestCount`. The complete cost is `null` when any call
has an unknown cost, or when the turn has no provider observations yet.

Each edition uses the pinned OpenAI model catalog for text, embeddings and
images. A text estimate uses the measured input and output, cache activity and
confirmed tier for that physical request. Long-context multipliers apply per
request. Time-dependent tier rates use the time the estimate is recorded.
Image estimates use the Images API's token modalities. OpenRouter provides
USD in `usage.cost`, and xAI provides USD ticks in `usage.cost_in_usd_ticks`.
The stored cost uses eight decimal places. Existing requests keep their
recorded price when the catalog changes.

The TypeScript tables in `packages/app/src/ai/modelPricing.ts` supply the two
native packages. After reviewing a table change with the shared pricing
fixtures, regenerate both embedded snapshots from the TypeScript checkout
with `node --import tsx contracts/sync-provider-pricing.mjs ../go ../rust --write`.
The edition verifier checks the snapshots and runs the same pricing cases
against each calculator. [Shared pricing cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/provider-pricing-v1.json)

The Notes generation scenario checks persisted summary, embedding and image
prices. The failover scenario checks OpenRouter's billed cost for direct and
queued requests. It reads the subtotal after the web process is replaced and
checks that complete cost stays unknown when a failed call lacks a price.
[Notes generation cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-generation-v1.json)
[Provider failover cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-provider-failover-v1.json)

The shared case has a queued turn waiting for a worker, a priced call,
a refusal without reported usage, a measured response with an unknown
price and a queued tool turn with two measured calls. It reads the
same totals after a host restart and rejects reads through another owner
or note.

The application's settlement hook can record a charge under the stable
root request ID after the provider result is saved. Go, Rust and TypeScript
test settlement-only retries that use the saved result. The Go regression
also simulates a charge whose acknowledgement was lost after commit.
Wallet ownership, conversion to credits and pre-call holds are separate
application policy.
[Shared Notes usage vectors](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-conversations.json)

### Queue a turn

Send the same question to
`POST /api/notes/{noteId}/conversation/queue`. The HTTP 202 receipt contains
`conversationId`, `requestId` and `jobId`. Include the saved
`conversationId` to queue a follow-up. Set `Idempotency-Key` to a fresh value
for each intentional send, then reuse that value on a retry. The same
submission returns its original receipt. A changed question or conversation
with that key returns HTTP 409.

Read `GET /api/notes/{noteId}/conversation/{conversationId}/runs/{requestId}`
for the saved `status` and completed `text`. The note owner can read a queued
turn before a worker starts. Its status moves through `queued` and
`running` to `completed` or `failed`. Read the conversation history for the
saved exchange.

The fixture submits both turns before starting a new host. The first
provider call receives only the earlier conversation and its own question.
The follow-up sees the completed first answer. The tests also exercise
receipt deduplication and denied reads through a different account or note.
[Queued conversation cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-conversations.json)

### Stop a conversation

Send `POST /api/notes/{noteId}/conversation/{conversationId}/stop` with the
owner's session cookie and the Notes browser origin. HTTP 204 acknowledges a
saved stop. It cancels the active turn and queued follow-ups in that
conversation. Their status reads return `cancelled`. Repeating the request
keeps those turns cancelled.

Accepted questions and completed replies remain in history. A stopped worker
loses permission to save new output. Send a fresh question with a fresh
submission key to continue in the same conversation.

The shared process case holds a streamed model request open in a dedicated
worker. It checks that another account cannot stop it, then observes the
actual provider connection close after the owner stops it. The queued
follow-up stays cancelled, the transcript retains both questions and a new
turn completes in the same conversation.

The Go worker uses the configured Notes relay to hear about committed stops and
new admissions. During a control connection outage the database fence still
applies. On reconnect the worker checks its active requests against the durable
cancellation state and checks for pending jobs. The shared process case also
disconnects and restores that link.

Go Notes can point additional web replicas at the same private relay as the
worker. The process case submits an authorized Stop through a second web
replica and observes the active worker's provider connection close. It also
stops a live web request from the other replica in both directions. The
replicas reconcile the durable state when their control link reconnects.
[Worker relay setup](#push-results-from-a-separate-worker)
[Stop and continuation cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-conversations.json)

### Steer a conversation

Send `POST /api/notes/{noteId}/conversation/{conversationId}/steer` with the
owner's session, the Notes browser origin, an `Idempotency-Key` and `message`.
Notes accepts trimmed text up to 4,000 UTF-16 units and a nonblank key up to
128 bytes. A matching active turn returns HTTP 200 with
`{ "accepted": true, "requestId": "…" }`. If there is no running turn, it
returns `{ "accepted": false, "requestId": null }`. Another owner or note gets
HTTP 404.

Use the same key when retrying one message during the same turn. The first
text and file list accepted for that key take effect once. Unread steering goes to the
next model call in acceptance order, after the current tool outputs. If
the turn finishes before the next model call, the worker receives the
unread messages and their files as ordinary queued follow-ups.

#### Attach an image to an AI turn

Upload a raster image to the same note with its image content type. Use the
returned ID in the optional `files` array when asking a question, queuing a
turn, or steering a running turn. The array accepts up to eight managed IDs.

```json
{
	"message": "Use the screenshot when checking the release steps.",
	"files": ["01ARZ3NDEKTSV4RRFFQ69G5FAV"]
}
```

Notes checks that each file belongs to the selected note and returns HTTP
404 for a foreign file. An opaque download already on the note returns
HTTP 400 when used as model input. History includes the accepted `files`
array on the corresponding user entry. Workers resolve private image bytes
at the model boundary. If a previously accepted image is unavailable, the
model receives a short notice in its place. Go and Rust give recent messages
priority within a per-call budget of eight user images and 16 MiB before
base64 encoding.

Apply the native AI schema expansion and update web and worker binaries
before accepting image attachments. The Rust API and worker profile built
without image processing returns HTTP 503 for image turns.

The shared fixture uploads PNG and WebP images, verifies their delivery on
direct, queued, inline and late turns, then checks saved IDs, retry order and
foreign access. It also checks that a replacement host can load an
attachment already saved in the conversation.
[Steering cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-conversations.json) ·
[Source and installed Notes runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-ai-attachments.mjs)

#### Attach a document to an AI turn

Upload a document to the selected note with its declared MIME type and
`X-Filename`. Notes accepts PDF, Word, Excel, CSV, TSV, Markdown and plain text
attachments up to the configured Notes upload limit, which defaults to 1 MiB.
A mismatched signature returns HTTP 400 at upload.
Referencing an opaque file in an AI turn returns 400, and a file from another
note returns 404.

```sh
curl "$NOTES_ORIGIN/api/notes/$NOTE_ID/attachments" \
	--cookie "$NOTES_SESSION_COOKIE" \
	--header "Origin: $NOTES_ORIGIN" \
	--header 'Content-Type: text/csv' \
	--header 'X-Filename: release-checks.csv' \
	--data-binary @release-checks.csv
```

Use the returned managed ID in the same `files` array as an image. The
first turn streams the document to `/files` with purpose
`user_data`, then sends an `input_file` part containing the provider receipt.
The file account is scoped by base URL and credential. A different account
receives its own upload. A restarted worker reuses a receipt for the same
account while the file is still authorized. History stores managed IDs.
Removing the Notes file removes its local receipt and makes later calls see
a short unavailable notice. The provider account controls its uploaded copy.
[OpenAI file input](https://developers.openai.com/api/docs/guides/file-inputs) ·
[OpenAI file upload](https://developers.openai.com/api/reference/resources/files/methods/create)

Apply the native media schema expansion before starting the new web and
worker binaries. The Go adapter uses its configured HTTPS provider's
Responses endpoint for document input. Rust documents work in the API and
worker build without image codecs.

The shared document fixture verifies exact multipart bytes, mixed document
and image order, same-account reuse after a restart, isolation between
rotated credentials and alternate base URLs, and removal without losing
the saved conversation.
Each edition uses a simulated provider.
[Document cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-documents-v1.json) ·
[Source and installed Notes runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-ai-attachments.mjs)

#### Read spreadsheet rows in an AI turn

Attach a CSV, TSV or XLSX file to a Notes turn. The model can request
`read_attached_rows` with the managed `file` ID, a `sheet` name or null,
a one-based `from`, and a `count` between 1 and 200. Returned rows
begin with the source row number. Dense pages may require a smaller count
to fit the agent's tool output budget.

The tool checks the conversation's accepted attachment list, and the
native Notes readers recheck current note ownership and adoption before
opening the file. A different attachment from the same note is refused
unless the user attached it to this conversation. The shared queued
turn reads a saved CSV after app replacement and verifies both a page
result and refusal of a separate file.

The installed Notes cases also read TSV, a named Excel sheet and a page
near the end of a saved workbook through the same worker tool. Enable
`spreadsheet-xlsx` when building a Rust API or worker profile that reads workbooks.
[Spreadsheet media contract](#read-spreadsheet-pages) ·
[Queued CSV case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-documents-v1.json) ·
[Shared spreadsheet pages](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/spreadsheet-rows-v1.json)

#### Compact a long AI conversation

Set `DB3_NOTES_COMPACT_AFTER_TOKENS` to a positive token threshold supported
by the configured Responses model. Notes sends the provider's compaction rule
with `store: false` and requests encrypted reasoning for stateless continuation.
[OpenAI server-side compaction](https://developers.openai.com/api/docs/guides/compaction#server-side-compaction)

When a completed model response returns a compaction item, use it as the
private input prefix on the next model call. Retain the response's reasoning,
assistant output, tool calls and tool results. A follow-up admitted during the
active turn still enters once, even if its saved message precedes the active
turn's answer. The authorized transcript keeps the original question and every
committed answer. The model checkpoint and encrypted reasoning stay private.

The checkpoint belongs to the exact model and Responses account. A different
model, endpoint or credential uses ordinary saved history. TypeScript
checkpoints that predate account binding also replay ordinary history.
Apply the updated AI schema before starting the Go and Rust roles.

The shared Notes test pauses compacting output, admits a follow-up, completes a
tool call, replaces the worker and rotates the credential. Each edition uses
its own queue, persistence and Responses adapter with a simulated provider.
[Compaction scenario](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-compaction-v1.json)

#### Inspect conversation context

Read `GET /api/notes/{id}/conversation/{conversationId}` as the note owner.
Alongside the messages, `context` is null before the first observation. A
measured snapshot has the following shape.

```json
{ "model": "test-model", "windowTokens": 192000, "inputTokens": 11, "status": "measured", "compactions": 1 }
```

Set `DB3_NOTES_CONTEXT_WINDOW_TOKENS` on the model's web and worker hosts
when you know its capacity. An omitted or zero setting leaves `windowTokens`
null. `inputTokens` measures the last observed model call. The value is null
when the provider omits it or when `status` is `compacting` or `compacted`.
A reported zero stays zero. A compacted call increments `compactions` once.
The next model call can supply a new measurement. Use `/runs/{requestId}/usage`
to read totals for billing.

Live agent observers receive `context.changed` when the writer commits a
measurement or compaction transition. After reconnecting, read the authorized
snapshot. Go and Rust also emit the event in the console stream. Notes uses the
same owner and note checks for the context and transcript. Apply the Go or
Rust migration before starting the updated processes.
[Shared measurement cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-compaction-v1.json)

#### Read a saved conversation snapshot

Read `GET /api/notes/{id}/conversation/{conversationId}/snapshot?view=conversation`
using the note owner's session. The snapshot returns saved `timeline` entries,
the current `run`, its `activity`, the last measured `context` and the number
of follow-up turns in `queued`, alongside the latest `attention` occurrence.
Each saved message keeps its identity when
loaded again. An active turn continues even if the viewing connection ends.

Use the returned `older` as `before` on `GET .../history?view=conversation&before=…`.
The cursor follows saved database order, including rows omitted from the viewer
projection. A null cursor ends paging. The recent page uses 40 rows by default
and the endpoint caps `limit` at 100. `view=status` returns the lifecycle and
context with an empty timeline. The owner and note must match on every read.

Apply the current database schema to the Go and Rust web and worker roles.
The snapshot retains the attempt and timestamps for newly started runs.
Earlier records can have an unknown start time. The process check uses the
framework client's snapshot validator while a separate worker is paused, after
web replacement, and when a second turn is waiting behind the queue head.
[Cross-edition process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-context-limit.mjs)

#### Notify the user about a conversation

Enable `DB3_NOTES_AGENT_ATTENTION=1` on the Notes web and worker roles.
Attention is saved with the terminal turn. A completed turn produces
`<requestId>:completed`. The model can use `notify_user` to save a bounded
note and urgency for its own turn. A completed turn that needs a decision
produces `<requestId>:input`. Failed and blocked turns preserve their own
kind. Retrying a turn preserves its saved notice. Stopping it preserves the
previous attention and drops the stopped turn's notice.

The owner reads `{ id, kind, urgency, note }` in either snapshot view.
The application can publish an approval with a stable occurrence ID and
an authorized audience. Opening a conversation marks its
`ai.conversation:<id>` inbox subject read, while the saved attention stays
visible. Only a separate application action can approve or resume work.

Configured delivery uses the existing recipient preferences and notification
worker. Push waits 15 seconds, or 5 for urgent notices. Email waits 10 minutes,
or 1 for urgent notices. The worker checks whether the inbox item is unread
before delivery. The application supplies the scope and link. A model
cannot choose its recipients or destination.

The shared case queues two turns and stops the web role before execution.
It checks owner-scoped attention, a stable link, and mail after reopening
only one conversation. Its browser mode verifies the acknowledgment through
the Notes page.
[Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-attention-v1.json) · [Process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-agent-attention.mjs)

#### Reconnect to a running conversation

Open the existing Notes socket at `/ws/notes` with the note owner's session.
Subscribe to `ai:conversation:{conversationId}:conversation`, or use the
`:status` suffix for context and lifecycle updates. The host rechecks the
session and current note ownership on subscription and before delivery.
The status view receives no assistant text.

The `updates` event uses the framework's `AgentLiveUpdate` envelope. Load the
HTTP snapshot on every successful subscription, including reconnection.
`text.delta` associates partial output with the attempt and its item ID.
The saved assistant item uses that same ID. `history.changed` causes an ordinary
saved-state refresh, and `context.changed` carries the current context observation.
If the browser misses a delta, the next saved snapshot supplies the complete
message. Disconnecting a viewer leaves the worker running.

Set the same `DB3_NOTES_REALTIME_TOKEN` on the web and worker roles. Set
`DB3_NOTES_REALTIME_URL` on the worker to the web role's private
`/_internal/realtime/publish` endpoint. One process can deliver through its local
socket service. The shared process check replaces the web host in the middle of
a streamed response, proves the worker sent a delta while the host was offline,
then verifies that the reattached client receives later text and recovers the
complete saved answer. It also exercises a revoked session and the status view.
[Cross-edition process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-context-limit.mjs)

#### Use the Notes assistant in the browser

Choose **Ask about this note** to open the latest conversation or an empty
composer. Select **Saved conversations** to switch, or **New conversation** to
start another. The URL restores the selection on reload.

`GET /api/notes/{id}/conversation` returns the owner's 20 most recent
conversations with `id`, `title` and `updatedAt`. The browser uses the
authorized snapshot and socket. **Send** queues a turn. **Stop** cancels open
work. **Retry send** reuses the submission key.

Sync the shared browser bundle with
`node contracts/sync-notes-assistant.mjs ../go ../rust`. Run
`node contracts/check-ai.mjs ../go ../rust --case ai.browser-assistant.v1`
to check navigation and stream recovery in a dedicated Chromium profile.
[Cross-edition process and browser check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-context-limit.mjs)

#### Recover from the context limit

If the model rejects an oversized input, the admitted queued turn reaches
`failed`. Its owner can read `error.code: "context_length_exceeded"` on
`/api/notes/{id}/conversation/{conversationId}/runs/{requestId}`. The error
has a safe message. A foreground refusal sends the same code with HTTP 502.
The code also survives a web or worker restart and stays scoped to its run.

The worker ends this delivery after the refusal, including when a tool already
finished. Usage reported on the rejected response contributes to the run's
usage. Rejected output is discarded. To continue, ask a new question with the
same `conversationId` and a fresh submission key. Notes keeps the saved
transcript and scopes the next turn to the same owned note. An application can
ask what remains and use its existing domain checks when the next turn changes
saved work.

Go hosts apply the AI migration before serving the updated run receipt. The
shared process check exercises an SSE refusal after a tool call, an authorized
read after restart, explicit continuation and a legacy JSON refusal. It uses
the same fixture in all three Notes editions with disposable MariaDB.
[Recovery fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-context-limit-v1.json) ·
[Cross-edition process check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-context-limit.mjs)

### Recover an expired worker attempt

The default worker policy in TypeScript, Go and Rust reclaims an expired
delivery even when its previous claim used the final try. The replacement
enters the handler with a fresh lease and an incremented attempt count.
Success completes the job. An ordinary error ends delivery once the try
budget is spent. A deliberate deferral restores the try and keeps the job
eligible. The old lease loses write access.
[Shared expired delivery cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/queue-expiry.json)

Set the failure budget with `maxTries` in TypeScript, `MaxAttempts` in
Go and `max_attempts` in Rust.

Queued agents use their saved checkpoints on replacement. The Go case
restores tool output and steering. The Rust case resumes settlement of
a finalized result without another model call.

Go and Rust also support ending an abandoned final attempt through an
explicit expiry policy. Previously accepted native jobs keep their expiry
policy and their dispatch receipts. In that mode, the replacement settles
the abandoned turn, preserves the order of waiting questions, and hands off
unread steering. Rust checks interrupted handoff and acknowledgement
recovery, and preserves finalized output for settlement.

## Prepare an application key

Run the local Notes `security:ensure-key` command before opening encrypted account
features. It uses a nonempty inherited `APP_KEY`, then the project's `.env`.
If both are blank, it saves one random 32-byte key in the portable `base64:`
format. The project filesystem needs hard-link support so concurrent setup
can share one prepared key. Existing nonempty values go through normal
security validation. [Filesystem reference](https://doc.rust-lang.org/std/fs/fn.hard_link.html)

Web and workers use this file when started from the project directory. Supply
the same deployment-managed key to both roles. Keep the key backed up separately
from the database.
[Setup cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/application-key-v1.json) · [Notes command check](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-application-key.mjs)

## Store encrypted model settings

Encrypted JSON uses the app key and binds ciphertext to the physical table
and column. A rename requires resealing. The model uses a long text column
and other fields for keys, defaults, generated values and indexes.
[Authenticated encryption in Go](https://pkg.go.dev/crypto/cipher#AEAD)

Allowlist the settings in the request that edits them and explicitly include
hidden fields when deriving rules. Required settings reject null and decoded
empty text on save. Pass null, empty input or JSON `null` to clear an optional
field. The JSON document `""` stores an empty string. Record output and Cloud
field settings omit both protected columns.

The shared suite checks SQL schema, request rules, rejected inputs, rotation
and reads across all writers. Selected ciphertext copied from a different
table or column fails authentication. Run with `--durable` in the edition
gate or `--packaged` in fresh projects.
[Encrypted settings fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/encrypted-json-v2.json) · [MariaDB suite](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-encrypted-json.mjs)

## Email a workspace memo

Set `DB3_NOTES_INTEGRATION_FROM` to a Resend sender and optionally
`DB3_NOTES_INTEGRATION_BASE_URL` for simulation. Activate Workspace Notes.
Use the owner's session and configured origin.

At `/api/note-workspaces/{organization}/integration`, `GET` returns `configured`.
Use `PUT {"apiKey":"…"}` to save or `PUT {"apiKey":null}` to clear the key.
`POST` on its `/send-memo` path emails the owner. `202` means Resend accepted
the request. [Resend API](https://resend.com/docs/api-reference/emails/send-email)

The [shared test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-workspace-integration.mjs) checks rotation,
restart, provider refusal and rejection of copied credentials.

## Extend the account model

Use the configured identity model for app-owned account fields. Password
registration and a new verified provider identity initialize the same model.
Notes records a private `account_created` lifecycle stage on insertion and
preserves the saved stage on sign-in and preference writes. Legacy nulls stay
null. App fields and dependent services use the table selected by Auth.

Read `GET /api/account/preferences` with a live Notes session. The response
contains `{"preferences":{"noteView":"list"}}` for a new account or an unset
legacy preference. Send `POST /api/account/preferences` from the configured
origin with a JSON `noteView` of `list` or `grid`. It persists on the signed-in
account and returns the saved preference. Repeating the same update is valid.
A missing session returns 401, a wrong origin returns 403, and an unsupported
value or extra field returns 400. The session and preference responses
project only their public fields.

The shared cases register with a password and simulated Google proof, exercise
account isolation, and read the saved preference after web replacement using a
new session. Native service cases load the configured model directly and verify
that a failed bearer insert rolls back the app-owned account fields. Go Notes
also runs sessions, recovery and account merge on a custom account table and
checks that the installed database refuses a change of table.
[Identity fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-identity-v1.json) ·
[Password and session cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-sessions.mjs) ·
[Provider case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-google.mjs)

### Use app-owned Auth tables

Bind provider links, sessions, recovery proofs and second factors before
generating migrations. The application's schema can add private fields to
these records. Reopen the service with the installed bindings and use an
explicit migration to move existing records when changing table ownership.

In TypeScript, extend the corresponding framework record classes and supply
the same definitions to the app's migration registry.

```ts
auth: {
	providerModel: NotesProvider,
	tokenModel: NotesSession,
	passwordResetTokenModel: NotesRecovery,
	twoFactorModel: NotesFactor,
}
```

In Go, bind the relations on the service and include its resulting
`Migrations()` in the app's migration plan.

```go
service, err = service.WithPersistenceTables(auth.PersistenceTables{
	Providers: "notes_auth_provider_links",
	Sessions: "notes_auth_sessions",
	PasswordResets: "notes_auth_recovery",
	SecondFactors: "notes_auth_second_factors",
})
```

In Rust, bind the relations before using `schema_statements()` to prepare
the application's migrations.

```rust
let auth = auth.with_persistence_tables(AuthTables {
	providers: "notes_auth_provider_links".into(),
	sessions: "notes_auth_sessions".into(),
	password_resets: "notes_auth_recovery".into(),
	second_factors: "notes_auth_second_factors".into(),
})?;
```

The [shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-persistence-v1.json) uses the configured
tables for password and external sign-in, bearer revocation, single-use
password recovery and encrypted authenticator state. An app-owned column
retains its value through reopening and credential updates. The native
cases also verify account consolidation with the configured tables.
[Persistence case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Extend the provider model

Bind the model to the provider relation named in the app's Auth migrations.
Migrate and backfill required app fields before using the model on existing
accounts. Its fields and write behavior run on password credential creation,
replacement and verified use, and when an external link is saved or refreshed.
Auth owns the link identifiers and the private password verifier. Use an
account-scoped lookup for internal records.

- **TypeScript** sets `auth.providerModel` to an `AuthProvider` subclass.
  Assign app values in `save()` before calling `super.save()`.
- **Go** uses `DefineProviderModel` and `BeforeSave`, binds it through
  `WithProviderModel` on the app-owned relation, and reads through `ProviderRecord`.
- **Rust** attaches a `RecordBehavior` to `ProviderModel::define`, binds it
  through `with_provider_model`, and reads through `provider_record`.

The [shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-provider-model-v1.json) checks a required
hidden field, normalized values, rejected refresh, password change and recovery,
and rollback of a rejected external enrollment. Two concurrent enrollments of the
same verified subject must converge on one account and provider link.
[Provider model case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Extend the session model

Add private fields to the configured session model. Migrate and backfill
those columns before opening Auth. Issuance and authenticated use save app
fields alongside session metadata. A rejected write leaves the saved state
intact. Auth owns credential identifiers. Scope internal lookups to the
authorized account.

- **TypeScript** extends `AuthToken`, sets `auth.tokenModel`, and overrides
  `save()` before calling `super.save()`.
- **Go** uses `DefineSessionModel` with `BeforeSave`, binds it through
  `WithSessionModel`, and reads through `SessionRecord`.
- **Rust** uses `SessionModel::define` with a `RecordBehavior`, binds it
  through `with_session_model`, and reads through `session_record`.

The [shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-session-model-v1.json) covers a required
hidden field without a database default, field normalization, failed
issuance and use, account-scoped reads and revocation.
[Session model case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Extend the recovery model

Migrate and backfill app fields on the configured password reset relation.
Both direct issuance and issuance inside an app's delivery transaction
save through the model. Auth keeps the verified account, recovery address,
proof digest and deadline bound together. Redemption consumes the proof and
revokes existing sessions while retaining the saved app fields.

- **TypeScript** sets `auth.passwordResetTokenModel` to a `PasswordResetToken`
  subclass. Assign app values in its `save()` override.
- **Go** binds a `DefinePasswordResetModel` model with `WithPasswordResetModel`.
  `BeforeCreate` initializes fields. `PasswordResetRecord` scopes trusted reads.
- **Rust** uses `PasswordResetModel::define` with a `RecordBehavior` and
  `with_password_reset_model`. Read app fields through `password_reset_record`.

The [shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-recovery-model-v1.json) verifies required
private data, a refused issuance, rollback with the caller's transaction,
reopened state and single-use redemption.
Its TypeScript model declares three fractional digits on `expiresAt` to
retain the same fractional deadline as the native schema.
[Recovery model case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Extend the two-factor model

Migrate and backfill the app's fields on its configured second-factor table.
Auth saves app fields with enrollment, verification attempts, and challenge
consumption under the account lock. The removal hook observes the accepted
proof's changes inside the same transaction. Replacing unfinished setup creates a
fresh record. Auth owns the encrypted authenticator state and recovery digests.

- **TypeScript** sets `auth.twoFactorModel` to an `AuthTwoFactor` subclass. Use
  `save()` and `delete()` overrides for app policy and metadata.
- **Go** binds `DefineTwoFactorModel` with `WithTwoFactorModel`. Set
  `BeforeSave` and `BeforeDelete`. Read app fields with `TwoFactorRecord`.
- **Rust** attaches `RecordBehavior` to `TwoFactorModel::define` and binds it
  with `with_two_factor_model`. Read app fields with `two_factor_record`.

Go and Rust assign record IDs on the first modeled save. Legacy enrollment
timestamps can be empty. The shared case checks scoped reads, normalized private
fields, failed attempts and rollback of refused replacement, sign-in and removal.
[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-two-factor-model-v1.json) · [Two-factor model case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Store private password fields

Password fields omit credentials from public records and Cloud table settings.
The default hash column is `VARCHAR(255)`. The default minimum is 12 UTF-16 code units.
Configure the physical column, hash width, requiredness and minimum independently.
Request rules include allowed hidden fields only on explicit request.

The bound verifier reads the loaded, saved credential. A blank assignment
cancels pending input and preserves an existing hash. A successful save
activates the replacement. After a failed write, retry with the pending input
or assign a blank value to cancel it. A blank update on a stale record leaves
a hash saved by another caller intact. Omitted projections carry no credential.

[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/password-fields-v1.json) · [MariaDB suite](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-password-fields.mjs)

## Use an application password verifier

An app can configure Auth with a provider for verifying stored credentials and
explicitly hashing a value. A custom provider can recognize earlier formats
during migration. Registration, password change and recovery write db3 scrypt,
so the provider also verifies that format.

Auth uses the configured provider for both known and unknown identities. A
provider-generated dummy credential supplies verification work for an unknown
account. Only an existing account with a verified credential can receive a
session. Password change and recovery keep the ordinary session revocation rules.

The shared fixture reopens Auth with an application provider, checks an existing
db3 credential, and imports an app-formatted credential into disposable MariaDB.
It verifies both formats, the unknown-account check and migration back to db3
scrypt on password change or recovery.
[Shared fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-password-hash-v1.json) · [Auth case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Limit failed password sign-ins

Notes counts consecutive failures against the exact normalized email for
registered and unknown identities. Normalization trims and lowercases the email.
The default threshold is 20 with a 15-minute cooldown. A successful verification
before suspension resets the counter. The first attempt after cooldown starts
fresh. During the cooldown a correct password is refused with the same
`429` response as any other attempt for that identity.

```json
{"error":"too_many_attempts","message":"Too many sign-in attempts. Try again later or use password recovery."}
```

The attempt row is durable across processes. The transaction holds the
identity's row lock while it verifies and records the result. Only the
committed threshold transition carries opaque occurrence IDs for trusted
application jobs. Read the row with `PasswordLoginAttempt.find` in TypeScript,
`FindPasswordLoginAttempt` in Go or `find_password_login_attempt` in Rust.
A recovery job compares the saved occurrence and checks the exact current
account before sending a proof. Public refusals contain only the error code
and message.
[MariaDB row locking](https://mariadb.com/docs/server/reference/sql-statements/data-manipulation/selecting-data/for-update)

The cooldown applies to password sign-in. Existing sessions and linked
external providers still work. Only successful identity-matched password
recovery clears the suspension early, in the transaction that replaces the
credential and revokes existing sessions. Requesting recovery and invalid proof
leave the suspension active.

Set `AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS` to an integer from 1 to 1000000 and
`AUTH_PASSWORD_SUSPENSION_DURATION_MS` from 1000 to 86400000 when overriding
the Notes defaults. The test uses concurrent sign-ins, a replaced web process
and the ordinary recovery worker against a disposable database. It sets the
fixture's saved timestamp to exercise elapsed cooldown deterministically.
[Shared policy and outcomes](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/password-suspension-v1.json) ·
[Notes verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-password-suspension.mjs)

### Change a signed-in password

In **Signed-in devices**, enter the current and new password. The form sends
`POST /api/account/password` from the configured origin with the live
session cookie and JSON fields `currentPassword` and `password`. The
replacement follows the Notes limit of 12 to 128 UTF-16 units.

Success returns HTTP 200 with `{"ok":true}` and expires the browser's
cookie. Password replacement, revocation of every existing bearer session
and invalidation of outstanding reset links and two-factor sign-in
challenges commit together. Sign in again with the new password and any
enrolled authenticator. Incorrect current proof returns HTTP 401.

The shared case forces a revocation write to fail and checks that the
existing password, reset proof and sessions still work. Two competing
changes using the same current credential admit one replacement. After
commit, the old proof and sessions fail and another account stays signed in.
[Notes password verification](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-password-suspension.mjs)

### Issue a session from verified authentication

An application can issue a bearer for a saved identity after it verifies
the required sign-in proof. Auth accepts host-owned device metadata and
expiry, stores a digest and returns the bearer and its public session ID.
Use that ID to associate application-owned settings with the new session.

Use a relative lifetime, a fixed UTC deadline, or no expiry. The fixed
deadline takes precedence. The shared fixture checks the saved deadline,
active device list and revocation. Rust also widens legacy bearer expiry
columns to UTC `DATETIME(3)` while preserving existing instants on migration.
[Session expiry cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/session-expiry-v1.json)

Set `DB3_NOTES_RENEW_SESSION_ON_PASSWORD_CHANGE=1` to keep the current
device signed in after a verified change. Notes locks and rechecks the
active session that authorized the request. The password change, prior
session and proof revocation and fresh bearer insertion commit together.
The route returns `{"ok":true,"sessionRenewed":true}` and sets a new
HttpOnly cookie. The device list shows exactly one new session for the
account. If bearer insertion fails, the old password, sessions and
recovery links are still usable.

The shared case forces the insertion to fail, then checks successful
replacement under competing requests. It verifies the old cookies fail
and the new bearer still works after the web process restarts.
[Notes replacement case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-password-suspension.mjs)

## Notes password recovery

Open **Forgot password?** on the Notes sign-in screen. Request a code,
then choose **I have a reset code**. Paste the code, enter and confirm the
new password, then sign in again. An enrolled authenticator still applies
at the next sign-in. The shared page lives at `/auth/recovery.html`.
[OWASP password reset guidance](https://cheatsheetseries.owasp.org/cheatsheets/Forgot_Password_Cheat_Sheet.html#user-resets-password)

Set `DB3_NOTES_RECOVERY_OUTBOX` to a private directory and start the local
Notes app with its database and worker. Send `POST /api/password/forgot`
from the configured origin with a JSON `email` field. Valid addresses for
both known and unknown accounts receive HTTP 202 with `{"ok":true}`, without
a session cookie. The app commits the durable job and a five-minute cooldown
for the canonical address together. The worker resolves the account, and the
auth service stores a digest and a one-hour expiry for its proof.

The file transport writes one private JSON file per delivered job with
`to`, `token` and `expiresAt` in Unix milliseconds. The test reads the
file independently of HTTP and demonstrates the same recovery contract in
each edition.
[OWASP password recovery guidance](https://cheatsheetseries.owasp.org/cheatsheets/Forgot_Password_Cheat_Sheet.html#forgot-password-service)

Send `POST /api/password/reset` from the configured Notes origin. The JSON
body contains `token`, `password` and, optionally, the `email` for that
account. The password follows the Notes limit of 12 to 128 UTF-16 units.
Success returns HTTP 200 with `{"ok":true}`. The credential update invalidates
the account's earlier sessions and outstanding reset tokens in the same
transaction. Use the ordinary login route to create a new session.

Expired, used and mismatched proofs return the same HTTP 400 response.
The case sends simultaneous requests for one address and verifies one
delivery. An unknown address receives the same acknowledgement and produces
no receipt. The case redeems the delivered proof concurrently with another
valid proof. One request succeeds, old sessions lose access, and another
account retains its session.
The Go suite also forces session revocation to fail and checks that the
credential and proofs can still be used after rollback.
[Shared recovery cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/password-recovery.json)

### Set a recovery link deadline

Auth defaults to a one-hour recovery lifetime. Trusted application code
can set a shorter lifetime or a fixed deadline on a single proof. A fixed
deadline takes precedence. A zero lifetime makes the proof expire immediately.
Use whole-second UTC deadlines for exact values across editions. The
TypeScript recovery table stores whole seconds.

The same options apply when the worker seals a message in its SQL
transaction. Deliver the proof after commit. The shared cases verify the
stored deadline, rollback, expiry refusal and single-use redemption. The
Rust Auth migration preserves the deadlines of previously issued proofs.
[Recovery deadline cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/password-reset-expiry-v1.json)

### Recover a password through mail

To use the mail transport in local Notes, set `DB3_NOTES_RECOVERY_PROVIDER`
to `resend` or `mailgun`. Leave `DB3_NOTES_RECOVERY_OUTBOX` unset. Configure
`MAIL_FROM` and the matching adapter settings from [Send transactional mail](#send-transactional-mail).
Keep the app and provider endpoints on loopback. Use the same persistent
32-byte `APP_KEY` in the web and worker processes, and apply the Notes
migrations before starting them.

The email links to `/auth/recovery.html#reset` on the configured app origin
and gives the code separately. Paste it in the form or send it as `token`
to `POST /api/password/reset`. Set `APP_ORIGIN` on separate workers so their
email links lead to the web process.

The worker commits the proof's digest and an authenticated, encrypted copy
of the prepared message together. A retry reuses the same message and code.
The worker clears the encrypted payload after provider acknowledgement or
when the proof is no longer usable. A delivery can be attempted for up to
one hour from admission. Later jobs prune expired delivery rows in batches.

Resend retries reuse the same idempotency key. A lost Mailgun acknowledgement
can produce a second email with the same code. The code remains single-use
with either provider.
[Resend retry contract](https://resend.com/docs/dashboard/emails/idempotency-keys) ·
[Mailgun send API](https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun/messages/post-v3--domain-name--messages)

Run the shared process test with `DB3_TEST_DATABASE_URL` set to a disposable
MariaDB login. The test uses local provider simulators and synthetic accounts.

```sh
node contracts/test-notes-recovery-mail.mjs ../go ../rust
```

Pass `--key-file` to provision the Resend case's key in the fixture project and
verify that a replacement worker and web process read the saved value.

Run the browser gate with installed Playwright Chromium. It opens recovery
from sign-in at a mobile viewport, uses the simulated email and verifies
that an authenticator recovery code is still required after the password
change.

```sh
node contracts/check-editions.mjs ../go ../rust --browser
```

Edit the shared HTML, CSS and script under `apps/starter/public/auth/`.
Run `node contracts/sync-notes-recovery-page.mjs ../go ../rust` to refresh
the embedded copies. The shared suite checks the copies before testing.

## Notes sign-in providers

Sign in to Notes and request `GET /api/auth/providers` to list the account's
login methods. The response contains safe display fields and an ID for
removal. Provider-owned subjects and credentials stay inside Auth.

Send `POST /api/auth/providers/{provider}` with `{"credential":"…"}` to
connect a verified external provider. Send `{"password":"…"}` to the
`password` path to add password sign-in to an account that lacks it. Send
`DELETE /api/auth/providers/{id}` to remove an owned provider. Each change
requires the configured origin and a session issued within the last 15
minutes. The last method stays in place even under concurrent removal.

`POST /api/auth/sign-in/{provider}` exchanges verified external proof for
a cookie. The registered namespace and exact provider subject identify a
returning account, including after a provider email change. First sign-in
creates a new account when the proved subject is unlinked and the email is
available. Linking to an existing email requires that account's recent
session. A conflicting link or last-method removal returns HTTP 409.
[Shared provider cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-providers.json) ·
[Notes provider gate](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-google.mjs) ·
[OpenID Connect identity claims](https://openid.net/specs/openid-connect-core-1_0.html#ClaimStability) ·
[OWASP reauthentication guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html#reauthentication-after-risk-events)

### Declare sign-in providers

Declare the enabled methods when composing the Auth service. Use the
configured provider name as the saved namespace for verified subjects.
Accepted audiences and password suspension settings belong to the host.
Omit or disable a method to stop accepting its proof. The saved links and
existing sessions remain available, and restoring the same name restores
sign-in for its previously linked accounts.

Hosts can check the canonical email before creating an account from a
verified external provider. Returning proof follows the saved link.
Notes reserves the configured `APP_ADMIN_EMAIL` address for host-owned
provisioning. Public password and external enrollment refuse that address.

A host can register an application-owned verifier under `password` to delegate
password sign-in. The password entry point sends `email` and `password` to
that verifier. Ordinary Auth link and session handling uses the configured
`password` namespace and the driver's verified subject. The external system
owns credential changes. Existing bearer sessions stay valid, and a failed
delegated proof leaves the account and its saved credentials intact.

The shared case verifies a successful first sign-in, a refused local password,
the last-provider guard and retained bearer access after replacing the driver.
Local password registration also refuses to create an account while an external
driver owns the namespace.
[Shared provider fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-password-provider-v1.json) · [Source and package runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

The Notes process case replaces the Google-enabled host with one that
omits Google. New Google proof receives HTTP 404, the existing session
can still read its links, and the original link works after re-enabling
Google. Notes reports an empty Google client ID in `GET /api/config`
while the verifier is disabled. The native service cases also exercise a
named external verifier with password sign-in disabled.
[Notes process case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-google.mjs)

### Configure Google sign-in

Set `GOOGLE_AUTH_CLIENT_ID` to the Google Identity Services web client ID.
Add trusted audiences through comma-separated `GOOGLE_AUTH_CLIENT_IDS`.
For Google Workspace, set `GOOGLE_AUTH_HOSTED_DOMAIN` to the allowed domain.
The browser callback sends JSON `{"credential":"…"}` to the same-origin
`POST /api/auth/sign-in/google`. The normal provider routes handle linking
and the same second-factor challenge as password sign-in.
[Google web setup](https://developers.google.com/identity/gsi/web/guides/get-google-api-clientid)

The provider verifies the RS256 signature and checks issuer, subject,
expiry and configured domain. Every audience and any authorized party
must be trusted. The signer can use either of the documented Google issuers.
The key cache follows the issuer's freshness headers, with a one-day cap.
[Google ID-token verification](https://developers.google.com/identity/gsi/web/guides/verify-google-id-token) ·
[OpenID Connect token validation](https://openid.net/specs/openid-connect-core-1_0.html#IDTokenValidation)

Use `DB3_NOTES_GOOGLE_JWKS_URL` for a loopback key fixture with a loopback
Notes web instance. The shared test starts each launcher against disposable
MariaDB, signs local tokens, and checks account and provider ownership,
key reuse and second-factor completion.

~~~sh
node --import tsx contracts/test-notes-google.mjs ../go ../rust
~~~

### Persist verified provider metadata

Auth saves the proved subject's provider name, email, verification time,
avatar and selected profile claims on its owned link. An authoritative
email claim can set the account's verification time when the provider
creates the account. A signed-in account's own avatar takes precedence over
the provider picture, which can fill an empty avatar on provider sign-in.
[Google provider email authority](https://developers.google.com/identity/gsi/web/guides/verify-google-id-token#verify-the-id-token)

If the provider later reports a different email, its exact subject still
identifies the original account. Auth refreshes the link's profile and
records a null provider verification time when the new proof lacks one.
Notes uses the settings projection for display fields. Trusted Auth account
lookups expose the account verification time and avatar. The private provider
row holds the provider's proof metadata.
[OpenID Connect claim stability](https://openid.net/specs/openid-connect-core-1_0.html#ClaimStability)

Apply migrations before starting the new Go or Rust runtime. Nullable
columns allow older binaries and sessions to use the expanded schema.
The shared Google fixture checks the stored account and provider values.
Append `--previous-native GO_BINARY RUST_BINARY` to exercise both native
upgrades with previously built launchers.

## Notes two-factor sign-in

Configure a persistent `APP_KEY` in the normal db3 32-byte key format and
apply the application's Auth schema. Start setup with a session from the
last 15 minutes at `POST /api/account/two-factor/start`. The response has
`secret` and `uri` for an authenticator app. Send the six-digit code to
`POST /api/account/two-factor/confirm` as `{"code":"…"}`. The response has
ten recovery codes to save privately. `GET /api/account/two-factor`
reports `enabled` and `recoveryCodesLeft` for the cookie's account.

Password and external-provider sign-in return `{"twoFactor":"…"}` for an
enrolled account. Submit `challenge` and `code` to `POST /api/login/two-factor`
to obtain the usual session cookie. The sealed challenge expires after five
minutes. Auth keeps up to 32 current challenges per account and accepts a
fresh 30-second authenticator step with one step of clock drift. A successful
redemption consumes that challenge and code in the same transaction as the
new session. Ten invalid proofs within the account's five-minute window
block further verification until the window ends.

Use `/api/account/two-factor/recovery-codes` to rotate codes or
`/api/account/two-factor/disable` to remove enrollment. Both accept a
current authenticator or recovery code. New recovery codes carry 80 bits
of randomness. Existing TypeScript recovery codes remain usable. Pending
sign-ins expire on password recovery, provider removal, or authenticator
removal. TypeScript challenges issued before the upgrade require a fresh
sign-in.
[Shared authenticator and Notes cases](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/two-factor-v1.json) ·
[RFC 6238](https://www.rfc-editor.org/rfc/rfc6238.html) ·
[OWASP multifactor authentication guidance](https://cheatsheetseries.owasp.org/cheatsheets/Multifactor_Authentication_Cheat_Sheet.html)

## Notes passkeys

Set `DB3_NOTES_PASSKEYS=1`, apply the Auth schema, and keep `APP_KEY` and the
exact `APP_ORIGIN` when replacing the web process. The origin uses HTTPS or
an HTTP loopback address. The relying party ID is the origin's hostname.
Modern browsers use the WebAuthn JSON methods to prompt for a credential.
[WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/)

| Request | Result |
| --- | --- |
| `GET /api/account/passkeys` | The signed-in account's active credentials as `passkeys`. Each has `id`, `name`, `synced`, `createdAt`, and `lastUsedAt`. |
| `POST /api/account/passkeys/options` | Returns `state` and browser `options` for discoverable, user-verified enrollment. |
| `POST /api/account/passkeys` | Accepts `state` and the browser's `response`. Returns the public `passkey` summary. |
| `POST /api/account/passkeys/:id/rename` | Updates the owned credential's `name`. |
| `POST /api/account/passkeys/:id/remove` | Retires the owned credential. An attempt to sign in with it fails. |
| `POST /api/login/passkey/options` | Returns `state` and discoverable sign-in `options`. |
| `POST /api/login/passkey` | Accepts `state` and the browser's `response`. Success sends the normal Notes session cookie. |

Both enrollment requests require a Notes session issued in the last 15
minutes. Every write requires the configured request origin. The browser
returns the sealed `state` within five minutes. The app verifies the
credential proof for the relying party, browser origin and challenge.
Retired credential IDs stay reserved. An account merge moves the active
credentials while keeping their authenticator handles usable.

Passkey sign-in verifies the user at the authenticator. Password sign-in
retains its configured two-factor flow. Two simultaneous copies of the same
assertion yield one session. A failed session insertion rolls back the
assertion claim so the request can retry. The shared case uses disposable
MariaDB and software authenticators for HTTP and Chromium tests.
[Shared authentication case registry](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-cases-v1.json)

## Manage signed-in devices

Notes uses the framework's Auth service to list an account's active sessions.
An active session is unrevoked and has a future expiry or an indefinite
lifetime. Each row contains a stable public ID, optional session name,
browser, operating system, device, last seen IP and location. It also includes
a display label and ISO UTC creation, activity and expiry timestamps or
null. Credential values, credential hashes and raw user agents stay private.
The request's verified session has `current: true`. Account owners see their
own inventory newest first.

| Notes route | Behaviour |
| --- | --- |
| `GET /api/account/sessions` | Returns `{ sessions }` with `Cache-Control: private, no-store`. |
| `POST /api/account/sessions/:id/revoke` | Returns `{ ok: true }` when one other active session owned by the caller was revoked. Competing revocations have one successful transition. Unknown, foreign, expired and revoked IDs all return 404. Targeting the current session returns 400. |
| `POST /api/account/sessions/revoke-all` | Revokes all unrevoked sessions for the caller, including expired ones. Returns `{ revoked }` with the affected count and clears the calling browser's session cookie. |

The routes require a live cookie. POST requests require the configured
same origin. A revoked credential fails subsequent authentication, including
after a web process restart. Ordinary authenticated requests already running
may finish. New sessions can be issued after revocation.

Notes records the IP from the HTTP transport and uses the browser's user
agent for display. A host using a trusted ingress can supply a location.
Issuance flags a new device for an account with prior sessions when none of
them has the same browser, operating system and device. Revoked sessions
still count toward the device history.

Go's additive migration accepts existing cookies and writes by an older
host. The first authentication or inventory read assigns an absent session
ID. Revocation also sets the effective expiry so older readers reject the
credential. The browser page, HTTP fixture and auth service all run against
disposable data. The shared fixture checks the account boundary, expiry,
concurrent revocation, cookie clearing and restart.

[Session fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/notes-sessions-v1.json) ·
[HTTP and browser test](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-notes-sessions.mjs) ·
[OWASP session management](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html)

### Reuse bearer checks in a request

Open one authentication scope per HTTP request. Ordinary verification of the
same bearer shares one account and session lookup and records the first
successful observation of device activity. Concurrent checks share the
in-flight result. The scope remembers a lookup that found no live session.
A storage error lets a later check retry.

Different bearers keep their account and session paired. Start each new
request or independently authorized socket message with a fresh scope.
Committed revocation through the scoped Auth service clears remembered bearer
checks. Sensitive actions still enforce their session issuance window.

`auth.request-scope.v1` runs against disposable MariaDB from source and
installed packages. It verifies one device write, independent nested
scopes, cached misses, retry after storage failure, fresh-session policy
and committed revocation. [Fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/auth-request-scope-v1.json) ·
[Runner](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/test-auth-persistence.mjs)

## Merge two accounts

After explicit confirmation of the surviving account, authenticate both
accounts with their required factors. A verified provider conflict identifies
the source inside the trusted host. Keep that account ID private. Recent
bearer proofs can be supplied to the merge in all three editions. The
service checks both proofs again with the account and session rows locked.
[Account-linking guidance](https://auth0.com/docs/manage-users/user-accounts/user-account-linking/link-user-accounts) ·
[MariaDB row locking](https://mariadb.com/docs/server/reference/sql-statements/data-manipulation/selecting-data/for-update)

The destination keeps its identity, password, factor, sessions and existing
provider links. An external source link moves if the destination lacks
its provider. The source account, remaining provider links, sessions,
authenticator enrollment and reset proofs are deleted. The host transfers
its owned data through the same SQL transaction. A failure leaves both
accounts and their data available for a retry.

The durable edition gate runs the fixture against the real Auth services and
disposable MariaDB. It verifies provider conflicts, rejection of a stale or
unrelated session, completion of the source authenticator challenge, an
attachment that stays with its note, rollback after an app write, one winner
among competing merges, and revocation of the source sessions and proofs.
[Account merge fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/account-merge-v1.json)

### Merge two Notes accounts in the browser

Set the same persistent `APP_KEY` on the Notes web replicas. Sign in to the
account to keep and select **Merge accounts**. Sign in to the source with its
password or linked Google identity, complete its authenticator or recovery
code step when requested, then confirm the two accounts shown. Sign in again
on the retained account if its session is older than 15 minutes.

Notes keeps the original session and stores the verified source in a
five-minute HttpOnly cookie scoped to the merge API. The application cipher
binds each proof to the exact destination session and its purpose. Google
must sign the supplied nonce and prove an existing subject. Confirming
sends the displayed source ID so a second tab cannot silently change the
account being merged. Cancel revokes the staged source session.
[Google nonce](https://developers.google.com/identity/gsi/web/reference/js-reference#nonce) ·
[OWASP reauthentication guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html#reauthentication-after-risk-events)

Run `node --import tsx contracts/test-notes-google.mjs ../go ../rust --browser`
with a disposable MariaDB URL in `DB3_TEST_DATABASE_URL`. The fixture uses a
dedicated Chromium profile and a loopback signer for the Google response.
It replaces the web process between verifying the source and confirming.
[Browser acceptance case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/verify-notes-browser-merge.mjs)

### Merge two Notes accounts over HTTP

Sign in to each account in a separate session and finish any authenticator
challenge. Within 15 minutes of both sign-ins, send `POST /api/account/merge`
with `{"confirm":true}` as JSON. Set `Origin` to the current Notes origin,
send the surviving account's session cookie, and pass the source session
token as `Authorization: Bearer <source session token>`. The endpoint returns
`200` with `{"ok":true}`. A `409` can indicate active work to finish or
stop before retrying. A stale or incomplete proof returns `401`.

For browser clients, `GET /api/account/merge` returns the retained account
and an optional Google nonce. `POST /api/account/merge/source` takes one of
`{email, password}`, `{credential, nonce}` or `{challenge, code}`. A first
factor can return `{twoFactor}` for the next request. A completed proof
returns `{source}` and sets the scoped cookie. Confirm with
`{confirm: true, sourceId}` or cancel with `DELETE /api/account/merge`.
Each mutation requires the current Notes origin.

The surviving account receives the source notes, private attachments, AI
history, inbox and notification history. Saved identifiers and file bytes
carry forward. The survivor's existing notification preference takes
precedence. Previously prepared email keeps its saved recipient. The Rust
demo also moves its user file libraries and the TypeScript starter retains
the source's Notes Studio grant. The source sessions stop working at commit.

The signed Google process check completes source MFA and exercises the same
HTTP cases in all three apps. It checks that pending edits and deletes recheck
ownership after a transfer and that moved data survives web replacement.
[Process acceptance case](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/verify-notes-account-merge.mjs)

## Upgrading a shared Redis queue

Use the Redis queue driver in each edition. TypeScript App 0.1.2 uses the same format as Go and Rust v0.1.0. The released
TypeScript App 0.1.1 expects an inline job ID and cannot consume native jobs.
The package version inside a local build alone does not prove compatibility.

| Edition | Connection and prefix | Worker entry point |
| --- | --- | --- |
| TypeScript | `new RedisQueueDriver({ url, keyPrefix: prefix })` | `new QueueWorker(app.queue, 'notes').workOnce()` |
| Go | `redis.Open(ctx, redis.Options{URL: url, Prefix: prefix})` in `queue/redis` | `worker.RunOnce(ctx)` |
| Rust | `RedisQueueDriver::connect(&url, &prefix, RedisQueueOptions::default()).await` with `redis-queue` | `worker.run_once(&stop).await` |

Use the same Redis endpoint, logical database, explicit environment prefix and
queue name. Register every job on every eligible worker. For example, all three
peers handle `notes.preview` on `notes`. A job goes to one available worker.
Use separate queues for capabilities that only one worker implements.

Agree the JSON fields, job name, retries and idempotency key before sending
work. Use strings for integers outside JavaScript's safe range. Pass identifiers
instead of credentials. Authenticate the Redis connection, restrict access and
check application permissions when loading a record. These checks cover
ordinary Redis jobs. SQL-backed run history, application-specific handlers and
external effects need separate contracts.

### Roll out and roll back

1. Prefer a fresh prefix. Start compatible consumers there, switch producers
   once and let the old workers drain the old prefix, including delayed jobs.
   Account for failed jobs before retiring their replay handlers.
2. To reuse a prefix, stop all old producers and workers first. Wait for
   in-flight work to finish or its reservations to expire. Check the backlog
   and rehearse with a disposable copy. The new driver reads legacy inline IDs
   and preserves the previous attempt count.
3. Keep old binaries off the upgraded prefix. For rollback, route new work to
   the isolated legacy pool and let compatible workers finish the new backlog.
   Never replay both copies of the same effect without deduplication.

### Verify with real workers

From the TypeScript repository root, use Node 24, the toolchains specified by
the native checkouts and a disposable local Redis 7.2 server. Supply absolute
checkout paths and a loopback URL with a port and database number.

```sh
npm ci
export DB3_GO_CHECKOUT="$(cd ../framework-go && pwd)"
export DB3_RUST_CHECKOUT="$(cd ../framework-rust && pwd)"
export DB3_TEST_REDIS_URL=redis://127.0.0.1:6379/0
export DB3_CONTRACTS_DIR="$PWD/contracts"
export RUST_MIN_STACK=16777216
sh contracts/redis-workers/verify.sh
(cd "$DB3_GO_CHECKOUT/queue/redis" && go test -mod=readonly -count=1 -run TestTypeScriptInteroperability .)
(cd "$DB3_RUST_CHECKOUT" && cargo test --locked -p db3-app --no-default-features --features redis-queue --test queue_redis)
```

The first check compares embedded Lua across editions, builds the
[Go](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/redis-workers/main.go) and [Rust](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/redis-workers/main.rs) peers and runs
[all nine dispatch and worker combinations](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/redis-workers/verify.ts). A final
concurrent round checks three distinct claims, retained results, an empty queue
and no terminal failures. The native suites use the [same fixture](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/fixtures/redis-queue-v1.json)
and [TypeScript peer](https://github.com/db3ai/framework/blob/framework-v0.2.0/contracts/redis-queue-peer.ts) to test handoff across attempts,
deferral, failure inspection and replay.

### Keep the drivers in sync

The field in `<prefix>:jobs` is the job ID. The JSON value holds the original
envelope. The claims hash stores the attempt count and current token. Redis
time controls expiry. Only a current, unexpired reservation may renew, settle
or release work. Deferral refunds an attempt. Keep handlers idempotent because
an external write can succeed before that worker loses its lease.

Edit [the Lua source](https://github.com/db3ai/framework/blob/framework-v0.2.0/packages/app/src/queue/drivers/redisQueueScripts.ts)
once, then run the following in coordinated development checkouts. Review the
generated diffs and run all three checks above before releasing any writer.

```sh
node contracts/redis-queue-scripts.mjs "$DB3_GO_CHECKOUT" "$DB3_RUST_CHECKOUT" --write
```
