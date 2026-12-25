# db3 Framework for Rust

This guide follows the common framework documentation sections. See the
[porting map](../PORTING.md) for covered paths and the remaining differences.

## Getting Started

Use a current stable Rust toolchain with Cargo, Git, a C compiler and a
fresh MariaDB development database. The starter runs a small HTTP service,
a worker and a scheduler in one process.

```sh
git clone --depth 1 --branch v0.2.0 https://github.com/db3ai/framework-rust.git
cd framework-rust
cargo run --locked -p db3-starter-rust -- commands
```

Create an empty database named `db3_rust` and grant your local development
user access to it, including schema changes. Replace the example user,
password and port below. Keep these settings in the same terminal.

```sh
export DB_CONNECTION=mariadb
export DATABASE_URL='mysql://db3:password@127.0.0.1:3306/db3_rust'
cargo run --locked -p db3-starter-rust -- apps:init
cargo run --locked -p db3-starter-rust -- apps:install hello
cargo run --locked -p db3-starter-rust -- serve-all 16
```

Open [the starter](http://127.0.0.1:3001) and check for `Hello from db3 Rust`.
Press Ctrl+C to stop it. On smaller machines, set `CARGO_BUILD_JOBS=1`
before the first build.

**Using db3 in an existing Rust project** — add this entry under
`[dependencies]` in your own `Cargo.toml`, then run `cargo check`.
The preview uses a Git tag. Commit your application's `Cargo.lock` to pin
the resolved revision.

```toml
db3-app = { git = "https://github.com/db3ai/framework-rust.git", tag = "v0.2.0", default-features = false }
```

Use the same Git URL and tag for the optional `db3-http-axum` and
`db3-ssr-vue` adapters or the standalone `db3-pure` helpers.

### Create a project from a local release

Unpack the [Rust v0.2.0 source archive](https://github.com/db3ai/framework-rust/archive/refs/tags/v0.2.0.tar.gz)
and follow the starter steps above from the extracted directory. For a fuller
example, the [Vue demo](../apps/demo/README.md) covers sign-in, private notes,
media, durable jobs, live updates and AI. Use a separate empty MariaDB database
with VECTOR support for Notes. Set the application origin explicitly to run
the web role. Without it, the seeded local demo requires a loopback database
whose name starts with `db3_rust_demo_`.

```sh
export DATABASE_URL='mysql://db3:password@127.0.0.1:3306/db3_notes'
export APP_ORIGIN=http://127.0.0.1:3002 HOST=127.0.0.1 PORT=3002
export DB3_DEMO_DATA_ROOT="$PWD/.db3/notes-data"
cargo build --locked -p db3-demo
./target/debug/db3-demo --migrate
./target/debug/db3-demo --web
```

Open [Notes](http://127.0.0.1:3002). Run `./target/debug/db3-demo --worker` in a second terminal with the same
Notes settings. The default demo includes Vue SSR and image processing.
For an API or worker build use `cargo build --locked -p db3-demo --no-default-features`.

### Read application configuration

Set `DB3_NOTES_ATTACHMENT_MAX_BYTES` at startup to cap uploads, page captures and
illustrations. The default is 1 MiB and the maximum is 64 MiB.
[Rust configuration](../packages/app/src/config/CONTRACTS.md) ·
[Shared configuration contract](../contracts/README.md#read-application-configuration)

### Install a feature app

Set up the starter's disposable database and use its compiled app catalogue.
Run installation and removal with the web and worker roles stopped.

```sh
cargo run -p db3-starter-rust -- apps:init
cargo run -p db3-starter-rust -- apps:install hello
cargo run -p db3-starter-rust -- apps:status
```

`apps:uninstall hello` removes enablement and retains data and migration
history. Install the compatible release again to admit the feature.
[Rust app lifecycle](../packages/app/src/apps/installation/README.md) · [Shared app contract](../contracts/README.md#install-a-feature-app)

### Install a packaged feature app

Build the catalogue generator from the matching framework checkout. Set
`DB3_FRAMEWORK_RUST` to that checkout before running the first command.
Run the remaining commands from the apps/demo directory. Use the
feature author's crate name and release.

```sh
cargo build --manifest-path "$DB3_FRAMEWORK_RUST/Cargo.toml" --locked -p db3-app --no-default-features --bin db3-apps
cargo add 'note-labels@=1.0.0'
"$DB3_FRAMEWORK_RUST/target/debug/db3-apps" src/packaged_apps.rs
cargo build --locked --bin db3-demo
./target/debug/db3-demo apps:install note_labels
```

Run the final command during maintenance after the host schema migration.
Commit `Cargo.toml`, `Cargo.lock` and the generated Rust file. Pass `--check`
before the output path in CI. Forward the same feature selection and, for
target-specific features, `--filter-platform TARGET` after `--`. Upgrade by
selecting the next version and repeating the build and install. For removal,
run `apps:uninstall note_labels` during maintenance, then `cargo remove
note-labels`, regenerate and rebuild.
[Rust package authoring](../packages/app/src/apps/installation/README.md#package-a-feature-app) ·
[Shared package lifecycle](../contracts/README.md#install-a-packaged-feature-app)

### Open a packaged feature in the browser

After installing a crate with browser assets, start Notes and sign in.
Open **Installed apps** from the workspace, then select a view. `db3-apps`
links its declared assets into the same Rust binary used by the web role.
After changing or removing a package, regenerate the catalogue and rebuild.
[Rust browser asset declaration](../packages/app/src/apps/installation/README.md#ship-browser-assets) ·
[Shared browser package contract](../contracts/README.md#open-a-packaged-feature-in-the-browser)

### Show app navigation for the current viewer

Set `AppDefinition::navigation` and use its `NavigationContext`. In Notes,
select a workspace under **Installed apps**.
[Shared viewer navigation](../contracts/README.md#show-app-navigation-for-the-current-viewer)

### Inspect the app catalogue

Call `manager.describe_running(&runtime)` for readiness or
`manager.describe()` for offline inspection. Sign in for `GET /api/apps`
or run `./target/debug/db3-demo apps:list --json`.
[Shared catalogue contract](../contracts/README.md#inspect-the-app-catalogue)

### Run app lifecycle hooks

Set `AppDefinition::lifecycle` with `AppLifecycle::after_install` for retry-safe
data setup after migration validation. Use `before_uninstall` to check whether
the feature can withdraw. Use the supplied SQLx connection for data writes in
the transaction. A failed setup needs a new install. A refused uninstall
preserves the installation and its work.

Use `AppLifecycle::start` to open process resources and call
`startup.defer(cleanup)` immediately after each acquisition. Dependencies start
first. Shutdown drains operations and cleans up in reverse order, including
after failed startup. Notes uses this hook to own its notification listener.
[Rust app reference](../packages/app/src/apps/installation/README.md#run-app-lifecycle-hooks) · [Shared lifecycle contract](../contracts/README.md#run-app-lifecycle-hooks)

### Manage a feature app online

Run one Notes process with `db3-demo --web` and `APPS_MANAGE_ONLINE=true`.
Set `APP_ADMIN_USER_ID` to an existing account with a verified email. Optionally
pin its email with `APP_ADMIN_EMAIL`. A same-origin session issued within 15
minutes can call `POST /api/app-management/workspace_notes/disable`. Use
`enable`, `uninstall` and `install` at the same endpoint to change its state.
The `apps` response includes the installed version and readiness.

In a custom host, call `host.manage(action, id).await` after verifying the
operator. Use `host.acquire()` and retain its lease through managed operations.
The Axum `managed_router` adapter does this for HTTP streams and WebSockets.
Notes closes active WebSockets during a change so clients can reconnect to the
new generation. Stop all roles and use offline maintenance for a multi-process
release.

[Rust app reference](../packages/app/src/apps/installation/README.md#manage-a-feature-app-online) · [Shared management contract](../contracts/README.md#manage-a-feature-app-online)

## Handle Requests

An `App` owns reusable services. Axum translates web transport into the public
request and response contracts. Use the same named route patterns with
`route` for buffered actions or `stream_route` for uploads and downloads.
Use `stream_route_with_body_limit` to give an upload its own request budget.
Use the application's network policy for outbound URL checks.
[Interfaces](INTERFACES.md) · [HTTP adapter](../packages/http-axum/src/lib.rs)

### Memoize request lookups

In a Notes handler, share a read for the already authorized owner.

```rust
let labels = app.request_context().remember("notes:labels", load_labels).await?;
```

The router scopes buffered and streaming work. Keys include the Rust value
type. Include the owner and query inputs in the key when they can vary.
[Request context API](../packages/app/src/server/request_context.rs) ·
[Shared contract](../contracts/README.md#memoize-request-lookups)

### Drain and cancel HTTP work

Use `db3_app::http::request_cancellation(&app)` to pass a signal to
request-owned work. Await `cancelled()` alongside the work. The lifetime
extends through deferred output. `db3_http_axum::serve` drains admitted requests
when its shutdown signal is cancelled.
[Shared contract](../contracts/README.md#drain-and-cancel-http-work)

### Bound request bodies

Check the browser write origin with `Router::set_request_admission`. Select
`BufferedBodyFormat::Json` and set `route_with_body_limit` for buffered JSON.
Notes uses 96 KiB for ordinary JSON and 8,192 bytes for imports. Use
`stream_route_with_body_limit` for binary uploads.
[Shared contract](../contracts/README.md#bound-request-bodies)

### Build application links

Set `APP_ORIGIN` for Notes. The recovery worker calls
`links.to("/auth/recovery.html#reset")` with that configured base.
[Rust URL service](../packages/app/src/url/mod.rs) ·
[Shared URL contract](../contracts/README.md#build-application-links)

### Import a linked note

Send `POST /api/notes/import` with the owner session, the Notes origin and
a JSON object containing `url` and `title`. A successful import returns an
owned note and the final source URL. The source serves nonempty UTF-8 plain
text within 20,000 decoded bytes and a five-second deadline.

The route uses `GuardedClient::fetch_stream` and consumes the bounded body.
Set `DB3_NOTES_IMPORT_ORIGIN` in trusted application configuration to choose
a single origin for the source and its redirects. An exact loopback origin
supports the local source fixture.
[Rust network service](../packages/app/src/network/README.md) ·
[Shared Notes import contract](../contracts/README.md#import-a-linked-note)

### Guard browser traffic

Run `cargo run -p db3-demo -- notes:browser-proxy` for an owned Chromium
context. In an app, use `db3_http_axum::browser_proxy::BrowserProxy::start`
with the same host destination policy.
[Browser transport contract](../contracts/README.md#guard-browser-traffic)

#### Capture a rendered page into a note

Use `db3_http_axum::browser_capture::BrowserCapture` with the owned Chromium
worker. Notes adopts the completed PNG through its private attachment library.
[Page capture contract](../contracts/README.md#capture-a-rendered-page-into-a-note)

### Validate request data

Check parsed request data before saving. Notes validates the supplied
writable fields and checks for omitted fields on creation.

```rust
use db3_app::validation::{validate, Rule, Rules};

let rules = Rules::from([("title".into(), vec![Rule::Required, Rule::String, Rule::MaxLength(120)])]);
let result = validate(&body, &rules);
```

Use the authenticated session and writable model fields when saving.
[Rust validation reference](../packages/app/src/validation/CONTRACTS.md) ·
[Shared request contract](../contracts/README.md#validate-request-data)

### Describe an app API

Declare an `ActionDefinition::described` and generate `route_open_api` and
`route_reference_for_routes` from the same `RouteContract`.
Bind input schemas and native parsers with `RouteInput::with_params`,
`with_query` and `with_body`. After authentication and feature admission,
read the HTTP request with `read_route_request`. Call `RouteInput::parse`
in the action shared by HTTP and tools.
For an upload, construct `RouteUpload` from the allowed kinds, limit and
folder. Call `receive_route_upload` from `ActionDefinition::described_stream`
with an authorized library resolver. Enable `image-processing` for PNG.
For a private file, use `ActionDefinition::described_stream` with a
`:file` path parameter and call `send_route_file` with a library resolver
that checks the actor's access.
[Shared API contract](../contracts/README.md#describe-an-app-api)

### Handle HTTP failures

Set `DB3_NOTES_HTTP_ERROR_BOUNDARY=1` on the web role to get a public support
reference for 5xx responses in protected environments. Look up that ULID
in `application.jsonl` under the Notes data root.

In your own app, install `HttpErrorBoundary::new(environment)` with
`router.set_http_error_boundary`. Call `record_http_error(&app, error)` in an
active action to retain an internal cause, and use `with_observer` for an
app-owned support store. Protected buffered input failures use `request_failed`
for size. Return `BufferedBodyFormat::Json` from admission for `bad_request`
on empty or malformed JSON. Signed callbacks can select `Raw`.
[Rust HTTP boundary](../packages/app/src/http/CONTRACTS.md#http-failures) ·
[Shared HTTP failure contract](../contracts/README.md#handle-http-failures)

### Read JSON in the browser

Open `/api/config` to see indented JSON. In your own app, call
`router.enable_browser_json_formatting()` and return buffered `Response::json`
values. The HTTP error boundary already enables this option. Streamed routes
keep their original body chunks.
[Shared JSON negotiation contract](../contracts/README.md#read-json-in-the-browser)

### Render a private note

Sign in to Notes, save a note, and open `/notes/<id>/view` on your app origin.
Use the ID from the Notes API. The server renders the saved title and body for
the owner on every request. A guest receives a 401 page and another account
receives the same 404 page as a missing note. Pages are private and uncached.

In your own app, load data within the authenticated viewer's scope. Create a
`DocumentTemplate::server_only`, render the body with a native `Renderer`, and
pass the status and title in `PageOptions`. Use `escape_html_text` when inserting
viewer-controlled text. This route works with `--no-default-features`.
[Rust server rendering reference](../packages/app/src/ssr/README.md#server-only-documents) ·
[Shared server rendering contract](../contracts/README.md#render-a-private-note)

### Render a public guide

Open `/guide` and select **Ask the Notes assistant**. The server returns a
public article with a canonical URL based on `APP_ORIGIN`, social metadata and
JSON-LD. The article carries a public cache policy. Unknown guide pages return
an uncached 404 with `noindex, nofollow`.

In your own app, register the guide routes with `Router::route`. Use a terminal
`*path` capture for the scoped fallback. Populate `DocumentHead`, set the status
and `CachePolicy` on `PageOptions`, then call `render_with_head` on a document
with `HEAD_MARKER`.
[Rust head renderer](../packages/app/src/ssr/README.md#document-head) ·
[Shared public guide contract](../contracts/README.md#render-a-public-guide)

### Load assets from a build manifest

The guide uses a hashed base stylesheet. The assistant article adds its list
styles from a second file. The stylesheet URLs and bytes come from the same
client build and are served with immutable cache headers.

Decode the build's module-to-file JSON as `ViteSsrManifest`. A renderer reports
modules through `render_with_modules`. Call `DocumentTemplate::render_with_manifest`
with a request-owned head. Set `preload_javascript` to `false` for a page without
hydration.
[Rust asset manifest API](../packages/app/src/ssr/README.md#client-build-assets) ·
[Shared asset manifest contract](../contracts/README.md#load-assets-from-a-build-manifest)

### Develop with live browser assets

Use Node.js 24 for this optional frontend workflow on macOS or Linux. Set
your Notes database environment, then build and migrate the native app.

```sh
cargo build --locked -p db3-demo
./target/debug/db3-demo --migrate
npm ci
APP_ORIGIN=http://127.0.0.1:5173 npm run dev
```

Open the Vite origin and edit the Vue tree in `apps/demo/client/app.js`.
The next SSR request uses the same source tree as the live browser client.
Rust retains identity, data and response assembly. Vite renders only the
projected page data sent through the launcher's private socket. Rebuild the
web role by editing Rust source. The running app keeps serving while Cargo
compiles. The browser reloads when the new process is ready. Compile errors
leave the current app available. If the replacement fails to start, the
launcher restores the previous binary. Use `npm run dev -- --prebuilt` to
develop browser assets with an existing binary.
For your own pages pass `ViteDevelopmentRenderer`
to the existing `DocumentTemplate` render API.
[Rust renderer API](../packages/app/src/ssr/vite_development.rs) ·
[Shared development contract](../contracts/README.md#develop-with-live-browser-assets)

## Handle Data

### Configure a database connection

Use `DATABASE_URL` or the individual `DB_*` settings for web and workers.
Set `DB_CONNECTION=mariadb` for Notes and its migrations.
Set `DB_POOL_MAX` to cap open connections per process. It defaults to ten.
Each database session uses UTC.
`DB3_DEMO_DATABASE_URL` supplies an explicit Rust Notes connection.
[Shared database contract](../contracts/README.md#configure-a-database-connection)

### Store a native vector

Add the field to your model using the settings that open its database.

```rust
let vector = VectorField::new(3).with_dialect(settings.dialect()).index_name("notes_embedding_cosine");
let embedding = Field::new("embedding", vector).required();
```

Select with `model.query(&database).includes("embedding")?` and read through
`record.get("embedding")?`. Call `.index(false)` to skip the index.
[Vector contract](../contracts/README.md#store-a-native-vector)

### Design tables from files

Store version-one JSON in `db3/tables`. Take a snapshot before editing. Use a
new migration ID for the plan. Adding a required field to an existing table
needs a data migration.

```sh
cargo run -p db3-demo -- db:table-schema > previous.json
cargo run -p db3-demo -- db:table-plan previous.json 20261213000000_review_tables
```

Review the SQL and commit the output's `artifact` object as
`db3/table-migrations/20261213000000_review_tables.json` alongside the source
changes. Apply it with `cargo run -p db3-demo -- --migrate`. Web and worker roles
require the reviewed schema to be installed. A label-only update can reuse
the current migration history. Run the migration command to publish its
updated field settings.

For your own project, `db::tables::TableRelease::load` returns the models and
can supply a reviewed migration set for your app's registry.

For an app in Cloud git, **Databases** commits edits on the environment's
branch when Cloud has the Rust planner configured. The release applies the same
`db3/table-migrations` artifact. Keep the migration ID in
`db3/table-migrations/head` current when saving a reviewed migration in a
Cloud branch.
[Table design contract](../contracts/README.md#design-tables-from-files)

### Store flags and counts

Add these fields to `Model::new`.

```rust
let enabled = Field::new("enabled", BooleanField::default()).default(Value::Boolean(false));
let count = Field::new("count", IntegerField::default().min(0));
```

Call `.big(true)` or `.unsigned(true)` on the integer builder for the SQL type.
[Field contract](../contracts/README.md#store-flags-and-counts)

### Store decimal values

Declare numeric review confidence with `.numeric()`.

```rust
let confidence = Field::new("confidence", DecimalField::new(4, 3).numeric());
```

Set `.min(...)` and `.max(...)` for assignment bounds. The reloaded value is
`Value::Float`. `DecimalField::new` also supports exact decimal text.
[Decimal contract](../contracts/README.md#store-decimal-values)

### Generate numeric primary keys

Pass `"number"` as the model's primary field and include
`Field::new("number", BigIncrementsField::default()).column("review_number")`.
After `review.save().await?`, `review.get("number")?` holds `Value::Unsigned`.
[Generated key contract](../contracts/README.md#generate-numeric-primary-keys)

### Declare choice fields

```rust
let stage = Field::new("stage", ChoiceStringField::new(["Pending", "Approved"])
	.default_choice("Pending"));
```

Call `.case_sensitive(false)` for case-insensitive matching and `.trim(false)`
to retain spaces. `.length()` sets storage size and `.max_length()` limits writes.
[Choice contract](../contracts/README.md#declare-choice-fields)

### Store UUID text

```rust
let key = Field::new("id", CharUuidField::default().generate_v4()).column("workspace_key");
```

Use the field for primary keys and regular text columns. `.length()` sets an
existing CHAR width. `.trim(false)` preserves spaces on assignment.
[UUID contract](../contracts/README.md#store-uuid-text)

### Store structured JSON

```rust
let settings = Field::new("settings", JsonField::default()).column("settings_doc");
let report = Field::new("report", JsonStringField::long_text()).column("report_doc");
```

Use `JsonStringField::text()` for `TEXT`. `Value::Json` supplies decoded
values and `Value::Text` supplies JSON text. Reuse a loaded object in `where_eq()`.
[JSON contract](../contracts/README.md#store-structured-json)

### Normalize string lists

```rust
let tags = Field::new("tags", StringListField::default().max_items(8).truncate(false));
```

[List contract](../contracts/README.md#normalize-string-lists)

### Store review URLs

```rust
let target = Field::new("target", UrlField::default()).column("target_url").required();
```

Use `where_null("source")` to select rows with SQL NULL in the optional source field.
[URL contract](../contracts/README.md#store-review-urls)

### Store titles and long text

```rust
let title = Field::new("title", StringField::new(24).max_length(8)).required();
let body = Field::new("body", TextField::default()).required();
```

Use `max_length()` to check writes without reducing the physical column width.
[Text contract](../contracts/README.md#store-titles-and-long-text)

### Store review contact emails

```rust
let contact = Field::new("contact", EmailField::default());
```

Use `.required()` on `Field` for mandatory addresses. The file-backed table
compiler uses the same field for `email` columns.
[Email contract](../contracts/README.md#store-review-contact-emails)

### Generate ULID model keys

`UlidField::default()` generates on creation.
Use `.generated(Generation::Database)` with a MariaDB default or trigger.
[ULID contract](../contracts/README.md#generate-ulid-model-keys)

### Store UTC timestamps

Notes uses `TimestampField::default().precision(3).auto(TimestampAuto::Both)`
for `updatedAt`.
[Timestamp contract](../contracts/README.md#store-utc-timestamps)

### Describe tables in Cloud

Notes uses its model's title to name rows in Cloud's **Database** view and
its link dropdowns.

```rust
let note = Model::new_with_label_fields("notes", "id", vec![
	Field::new("id", UlidField::default()),
	Field::new("title", StringField::new(120)).label("Title"),
], &["title"])?;
```

Run `cargo run -p db3-demo -- --migrate` to publish the configured models'
metadata. Run it again after a label-only change. In your own migration
command, call `db::field_settings::write_field_settings` after applying the schema.
[Shared field settings contract](../contracts/README.md#describe-tables-in-cloud)

### Define a record and scope its query

Field definitions bind state to each record. Each field owns validated input,
SQL encoding and hydration, and its display value. Use an application media
resolver to project an authorized avatar URL from a stored media ULID.
[Shared field and record contracts](../contracts/README.md#field-composed-records)

### Link related records

Call `.on_delete(ReferentialAction::SetNull).on_update(ReferentialAction::Cascade)`
on a `LinkField`. Assign `Value::Json(json!({"reviewerKey": id}))` using the
target's logical key. Use `LinkState::reference()` or `with_relation("reviewer")`.
[Rust link guide](../packages/app/src/db/README.md#link-related-records) · [Shared link contract](../contracts/README.md#link-related-records)

### Trash and restore records

Set `Model::with_soft_deletes("deletedAt")` with a nullable timestamp field.
Use the owner-scoped query to list trashed rows, restore a row, or permanently
remove selected records.
[Rust trash guide](../packages/app/src/db/README.md#trash-and-restore-records)

### Plan and apply migrations

Add reviewed SQL to the app's `MigrationSet`. Preview it with
`plan_install()` and the current ledger. The starter's `apps:install`
command applies the assets through `AppManager` before the app starts.
An uncertain step requires inspected repair.
[Rust migration guide](../packages/app/src/db/migrations/README.md)

### Generate migrations from models

Review and commit the migration and its snapshot in `db3/model-migrations`.

```sh
cargo run -p db3-demo --no-default-features -- db:make-migration add_review_fields
cargo run -p db3-demo --no-default-features -- db:migrate
cargo run -p db3-demo --no-default-features -- db:check
```

[Shared migration workflow](../contracts/README.md#generate-migrations-from-models)

Run `apps:make-migration review_labels NAME`, commit
`db3/app-migrations/review_labels` and run `apps:install review_labels`.

### Inspect live database schema

`cargo run -p db3-demo --no-default-features -- db:schema-inspect schema.snapshot.json`
reports whether the model's MariaDB schema matches and remains compatible.
Pass a shared version-one inspection snapshot. Use `migrations::inspect_schema`
in application code. Drift returns a JSON report and exits 1.
[Schema inspection contract](../contracts/README.md#inspect-live-database-schema)

### Adopt an existing schema

Run `cargo run -p db3-demo --no-default-features -- db:migrate --baseline-if-matching`
with Notes roles stopped. The command checks the compiled `demo` model and
authored schema. The receipt lists adopted migration IDs under `baselined`.
[Shared adoption contract](../contracts/README.md#adopt-an-existing-schema)

### Monitor database queries

Set `PLATFORM_QUERY_MONITOR=slow` on the Notes web role and optionally
set `PLATFORM_QUERY_MONITOR_SLOW_MS` and `PLATFORM_DEVTOOLS_EVENTS_URL`.
Save a note and inspect the `db.query` events for its `notes` category.
Use `PLATFORM_QUERY_MONITOR_BINDINGS=false` to keep parameter values out
of the events.
[Shared query monitor contract](../contracts/README.md#monitor-database-queries)

### Project joined rows

Read `GET /api/notes/:id/overview` as the owner. The result joins the note
to its highest-id ready attachment. An empty join returns null attachment fields.
Use `Projection::new` with fields reused through `ProjectionField::from_model`
or `ModelProjectionOptions`, then call `projection.from_mysql_row`.
[Shared projection contract](../contracts/README.md#project-joined-rows)

### Page and filter records

Use `GET /api/notes?from=2026-11-09&before=2026-11-11&limit=20&offset=20`.
Call `where_gte("createdAt", from)?` with the timestamp field value.
`query.clone().count().await?` returns the filtered total before paging.
[Shared query contract](../contracts/README.md#page-and-filter-records)

### Patch matching records

Pass trusted values to an owner-scoped query.

```rust
let changed = model.query(&database)
	.where_eq("owner", owner)?.where_eq("id", id)?.where_eq("title", expected)?
	.patch(std::collections::BTreeMap::from([("title".into(), result)])).await?;
```

[Shared bulk update contract](../contracts/README.md#patch-matching-records)

### Validate record updates

Call `note.validate().await?` to check loaded fields before `note.save().await?`.
Failures use `DbError::Fields`.
[Update validation contract](../contracts/README.md#validate-record-updates)

### Explore the app in the console

With Node.js on PATH, run `cargo run -p db3-demo --no-default-features -- repl`,
then `await Note.query().limit(5).all()`.
[Shared console contract](../contracts/README.md#explore-the-app-in-the-console)

### Cache and storage

Both local and S3 storage support bounded, scoped operations. The media service owns file
metadata, upload recovery and image variants.
Notes enables `db3-app/image-processing` by default for reconstructed image
uploads and WebP variants. The API and worker profile and the Cargo starter
can omit the codecs. Enable `image-processing` when your app needs the
built-in image engine. [Media feature guide](../packages/app/src/media/README.md)

Rust consumers can select the local adapter profile with
`default-features = false` on their `db3-app` dependency. Enable
`redis-cache` for the namespaced Redis driver and `s3-storage` for S3.
The Notes demo and starter select the local profile. The default framework
package provides both optional adapters.

[Records and fields](../packages/app/src/db/README.md) ·
[Migrations](../packages/app/src/db/migrations/README.md) ·
[Storage](../packages/app/src/storage/README.md) ·
[Media](../packages/app/src/media/README.md)

### Select a cache store

Set `DB3_NOTES_CACHE_STORE=memory` for local storage. In application code,
pass the default name and store definitions in `CacheConfig` to
`Cache::configured`. Give the resulting cache to `App::provide` during bootstrap.
Store names and Redis connection settings trim ECMAScript whitespace.
[Cache settings](../contracts/README.md#select-a-cache-store)

### Share memory cache values

Open the named memory store with `Cache::configured_with_shared_values`.
Use `SharedValue::new`, `set_shared`, `get_shared` or `get_or_set_shared`.
`update` commits an edit under the value's lock and `snapshot` returns
independent JSON. In Notes, set `DB3_NOTES_CACHE_CLONE=false`.
[Shared value API](../packages/app/src/cache/value.rs) · [Ownership contract](../contracts/README.md#share-memory-cache-values)

### Derive cache lifetimes from values

Use `cache.get_or_set_with_policy(key, loader, options)` with
`ValueCacheOptions`. The `ttl` and `refresh_threshold` callbacks receive a
`&serde_json::Value` and return a `Duration`. In Notes, the TTL uses the
loaded count and the threshold uses the cached count. `Duration::ZERO` as TTL
keeps the value without expiry.
[Notes count](../apps/demo/src/notes_stats.rs) · [Cache policy contract](../contracts/README.md#derive-cache-lifetimes-from-values)

### Invalidate a cache key

`cache.forget(key).await?` acknowledges an absent key too. A Redis write
failure follows the configured policy. Call `with_in_flight_writes()` when
constructing the cache to let an accepted load refill an invalidated key.
Notes selects this policy and runs `app().call('cache:forget', key)` in its console.
[Invalidation contract](../contracts/README.md#invalidate-a-cache-key)

### Use portable cache keys

Keys trim ECMAScript whitespace at both ends, including U+FEFF. U+0085
is significant. Blank keys fail and long keys keep their full spelling.
[Key contract](../contracts/README.md#use-portable-cache-keys)

### Use a shared Redis cache

Set `DB3_NOTES_CACHE_STORE=shared`, `DB3_NOTES_CACHE_URL` and
`DB3_NOTES_CACHE_NAMESPACE` on each replica. The namespace uses 1 to 200 letters, digits, underscores
or hyphens. Use a `redis://` URL on the private network and start the demo
with `cargo run -p db3-demo --features redis-cache`. `GET /api/notes/stats`
reads the owner's shared count. Creating or deleting a note expires that
count on every replica.
Set `DB3_NOTES_CACHE_FAILURE=bypass` to load counts from MariaDB during a
Redis outage, or `strict` to surface failed cache writes.

Enable `redis-cache` to select a Redis definition from `CacheConfig`.
[Rust cache contract](../packages/app/src/cache/CONTRACTS.md) ·
[Shared Redis cache contract](../contracts/README.md#shared-redis-cache)

### Attach private files

Sign in, create a note and send its owner-scoped attachment endpoint a binary
body with `X-Filename`. Keep the same browser origin for uploads and deletions.
Each file gets a distinct ID and stays private. Remove the files before
deleting the note.

The demo applies the additive attachment migration and stores bytes in
the `files` directory under `DB3_DEMO_DATA_ROOT`. Keep the same database and
data root across restarts. Use `Media::store_file` with an authorized library
for the upload and `Media::read_file` for the download.
[Notes attachment contract](../contracts/README.md#notes-private-attachments) ·
[Demo route source](../apps/demo/src/attachment_routes.rs)

### Use S3-compatible storage

Enable `s3-storage` and call `S3Config::from_provided` with the named disk in
`DB3_STORAGE_DISKS`. Construct an `S3Disk` and register it with the
application's `Storage` service. S3 moves check the completed copy response
before removing the original. Listings fetch pages on demand.

Use `disk.delete("exports/old.json").await?` on the selected disk. It reports
presence at HEAD after DELETE succeeds, even for a missing key. A refused
request returns an error.
[Rust Storage configuration](../packages/app/src/storage/README.md) ·
[Shared S3 acceptance cases](../contracts/README.md#s3-compatible-storage)

### Browse private media folders

Use `media.root_for`, `ensure_folder`, `attach_file` and `items` with the
authorized `MediaLibrary`. `attach_file_with_meta` sets placement metadata.
Notes exposes placements and the tree alongside its attachment routes.
[Media folder contract](../contracts/README.md#browse-private-media-folders)

### Share media paths with file versions

Use `media.store_item_version` with an authorized library and an absolute
media path. It keeps the placed item's ID and adds a revision. Use
`find_item_version` to select a revision and `delete_versioned_item` to release the path.
`--migrate` adds the shared catalog fields for existing Notes installations.
[Shared path contract](../contracts/README.md#share-media-paths-with-file-versions)

### Write a revision by stable item ID

Post `{"content":"# Revised brief"}` to the workspace file's `/versions` route.
With an authorized library call `media.store_version(&library, item_id, reader, limit, RevisionOptions::default())`.
Its options can override the inherited filename, MIME type and source and set revision metadata.
[Shared revision contract](../contracts/README.md#write-a-revision-by-stable-item-id)

### Choose a disk for Notes attachments

Choose the named disk for new uploads with `DB3_NOTES_DISK` and supply its
definition in `DB3_STORAGE_DISKS`. The local fallback uses
`DB3_NOTES_FILES` or the `files` directory under `DB3_DEMO_DATA_ROOT`.
To use a bucket, start `cargo run -p db3-demo --features s3-storage`.

Downloads and deletions use the disk recorded with each file. In framework
code, `Media::store_file_on_disk` accepts an explicit disk at upload time.
[Shared Notes disk contract](../contracts/README.md#notes-attachment-disks)

### Write public and private media

Write a new file to an authorized library with a named disk and optional
visibility. Omitted visibility defaults to private.

```rust
let file = media.store_file_with(
	&library, "scan.png", "image/png", reader, limit,
	StoreFileOptions { disk: Some("uploads"), visibility: Visibility::Public },
).await?;
```

Notes accepts a canonical raster at `POST /api/notes/:id/public-images` from
the note owner. Follow its `Location` header to read the image without a
session. Delete it through the owner's normal attachment route. File
permissions or bucket ACLs apply at write time. The Notes read route checks
the saved visibility and note association before serving the raster. Run
`--migrate` to add the private default for existing file rows.
[Shared visibility contract](../contracts/README.md#write-public-and-private-media)

### Choose managed upload types

Import `IMAGE_UPLOAD_TYPES`, `DOCUMENT_UPLOAD_TYPES` and `upload_accept`
from `db3_app::media`. Pass the selected kinds to the upload route and use its
documented `x-db3-upload` extensions and byte limit in the chooser. Build the
Notes executable with `image-processing` to reconstruct accepted rasters.

In Notes, sign in and open **Installed apps**. Choose a workspace with
Workspace Notes enabled and open **Memo**. Choose and upload a file under
**Workspace files**, then follow the receipt link to download the private file.
[Shared upload contract](../contracts/README.md#choose-managed-upload-types)

Routes can opt into `VIDEO_UPLOAD_TYPES` for MP4, QuickTime and WebM.
The Workspace Notes upload route accepts a one-request upload or a resumable
upload using Tus version, length and offset headers. Each request checks the
signed-in account and workspace. A repeated final part returns the saved
file receipt.

Set `DB3_NOTES_UPLOAD_DIRECTORY` to a private directory shared by every web
process that serves the same resumable uploads. It must support file locking
and atomic rename. Notes defaults to `resumable-uploads` under
`DB3_DEMO_DATA_ROOT`. Sessions expire after one day. Finalized files stay on
their recorded storage disk.

### Stream directly to a workspace disk

Use `RouteUpload::stream` with `StreamUpload` when the app owns the
destination. The `accept` callback checks the caller's disk and path before
uploading. The `write` callback reads the bounded stream through EOF and
returns the receipt. Use `serve_stream_route_upload` and
`serve_resumable_stream_route_upload` for one-request and resumable
uploads. A route can accept every file name or declare allowed kinds and
override their limits with `with_type_limits`.

In Notes, the workspace's `/storage/file` action writes the chosen disk
and path. Omitting the path uses the file name. The `/storage/import`
action takes text up to 64 KiB and PDF up to 128 KiB. Both actions send
the whole file to the same writer after the final part. A committed receipt
can be replayed. If a process fails before saving the receipt, the writer can
run again. Notes publishes by replacing the file at the authorized path.
[Shared disk upload contract](../contracts/README.md#stream-directly-to-a-workspace-disk)

### Discover storage disks

Run `app().call('storage:disks', null)` in the Notes console to list declared
names and the default for new writes. Use `storage.disk_names()` for bound
instances. [Disk inventory contract](../contracts/README.md#discover-storage-disks)

### Register a custom storage provider

Pass app and host declarations to `ConfiguredStorage::new`. Register
an async factory with `register_driver` and resolve its disk with
`disk(name).await?`. Use `set_disk(name, instance).await` to replace a
binding. Notes supports the `notes-archive` driver with an `archiveRoot`.
[Provider contract](../contracts/README.md#register-a-custom-storage-provider)

### List stored files

Use `StorageDisk::list(path, deep)` to stream from a named disk.
`Entry::size_bytes()` returns `Some(0)` for a listed empty file.
In the Notes console, open the same disk with a bounded preview.

```js
await app().call('storage:list', { disk: 'archives', path: 'exports', deep: true })
```

Local listings omit size. S3 lists file sizes and available modification times.
[Listing contract](../contracts/README.md#list-stored-files)

### Inspect and publish local files

Stage `exports/draft.json` on the `archives` local disk in `DB3_STORAGE_DISKS`.

```rust
let archive = storage.disk("archives")?;
let entries = archive.list("exports", true).await?;
let draft = archive.get("exports/draft.json", 64_000).await?;
archive.copy("exports/draft.json", "exports/mirror.json", 10 * 1024 * 1024).await?;
archive.move_file("exports/draft.json", "exports/current.json").await?;
```

Copies and moves preserve the source's Unix permissions when replacing a file.
In the Notes console, pass `operation: 'read'` and `maxBytes` to `storage:local` for text.
[Read contract](../contracts/README.md#read-stored-bytes-and-text) ·
[Shared local disk contract](../contracts/README.md#inspect-and-publish-local-files)

### Use portable storage paths

Both `exports/./note.json` and `exports/note.json` open the same file.
Local and S3 operations check each segment before using the resolved key.
Use `read_stored` for an exact key from authorized retained metadata.
[Shared key contract](../contracts/README.md#use-portable-storage-paths)

### Back up an application database

Give the MariaDB worker `mariadb-dump`, a private `DB3_NOTES_BACKUP_DIR`
and `DB3_NOTES_BACKUP_CLIENT_FILE` pointing to its client options.

```sh
cargo run -p db3-demo -- queue:dispatch demo.database-backup \\
	'{"backupId":"01KD2SGVR00000000000000001","createdAt":"2026-12-12T09:30:00.000Z","trigger":"manual"}' \\
	--queue=notes-backups
cargo run -p db3-demo -- queue:work --once --queue=notes-backups
```

[Shared backup contract](../contracts/README.md#back-up-an-application-database)

### Serialize durable work

Registration trims name whitespace. Saved names match exactly. Up to eight
distinct records load at once and repeats share one `Arc`. Notes checks
ownership before rendering a preview.
Saved object validation follows array-index order, then authored property order.
Ordinary numbers use binary64 precision. Keep exact larger integers as
decimal strings. Numeric record IDs must be safe integers.
Numeric overflow and excessive nesting fail at the affected field.
Use `deserialize_json` for stored bytes and `deserialize` for a decoded value.

```rust
let envelope = serializer.serialize(&request)?;
let restored = serializer.deserialize_json::<PreviewRequest>(&payload, &database).await?;
```

[Rust reference](../packages/app/src/serialization/README.md) ·
[Shared serializer contract](../contracts/README.md#serialize-durable-work)

### Upload larger Notes attachments

Set the [startup limit](#read-application-configuration). Send the file to the
owned attachment route. `S3Disk::write_stream` confirms the object before
Notes adopts it.
[Notes attachment contract](../contracts/README.md#notes-attachment-disks) ·
[Shared multipart contract](../contracts/README.md#write-a-multipart-s3-object)

### Preview private images

Open an owned attachment's `/image?w=640` route. Set
`Media::with_image_variant_cache` and stream the result from
`open_image_variant(&library, id, Some(640))`.
[Shared image contract](../contracts/README.md#preview-private-images)

### Reconstruct uploaded images

Post to `/api/notes/:id/attachments/image` to place a reconstructed image in
the note's private tree. Call `Media::store_reconstructed_visible_image` with
the authorized library and reader. Set the disk and placement with
`ReconstructedImageOptions`. Enable `image-processing` or `image-avif`.
[Shared reconstruction contract](../contracts/README.md#reconstruct-uploaded-images)

### Read spreadsheet pages

Pass an authorized library and managed file ID to `Media::read_rows`.
Rows start at 1. Use `more` to request another page, or set `count` to zero
to check whether a row exists at or after `from`.

```rust
let page = media.read_rows(&library, file_id, RowsInput {
	sheet: Some("Sales".into()), from: 2999, count: 3,
}).await?;
```

The default Notes build includes XLSX. Add `spreadsheet-xlsx` when
building the API and worker profile with workbook support.
[Shared spreadsheet pages](../contracts/README.md#read-spreadsheet-pages)

## Realtime

### Publish a committed application event

Register on `host.events()` from the app's startup hook and defer removal to
shutdown. Notes dispatches `NoteCreated` after commit. Its listener publishes
the owner's invalidation and delivers the Notes notification.

```rust
let listener = host.events().listen_async::<NoteCreated, _, _>(move |event| {
	deliver_note_created(services.clone(), event)
});
host.events().dispatch(NoteCreated { user, id, title }).await?;
host.events().forget::<NoteCreated>(listener);
```

Use `listen` for immediate listeners or `listen_async` for awaited work.
[Event contract](../contracts/README.md#application-events)

### Watch Notes changes

Sign in and connect to `/ws/notes` on the app's HTTP origin. Wait for the
subscription acknowledgement on `notes:{ownerId}` or `note:{noteId}`, then
read the authorized Notes endpoint. Edits send a `changed` invalidation.
On reconnect, subscribe again and reload the latest HTTP state.
[Shared Notes socket protocol](../contracts/README.md#notes-realtime)

Use `WebSockets::mount` on the application router with `ChannelDefinition`
policies. Pass the exact browser origin and the existing cookie resolver in
`SocketOptions`. Call `WebSockets::close` when stopping the HTTP role.

```rust
sockets.publish(&format!("notes:{owner_id}"), "changed", serde_json::json!({
	"noteId": note_id, "operation": "updated"
})).await?;
```

The demo preserves its existing Vue workspace socket at `/demo/ws`.
[Realtime service](../packages/app/src/websocket/README.md) · [Axum adapter](../packages/http-axum/README.md)

### Connect a browser client

Serve `db3_app::websocket::BROWSER_CLIENT_SOURCE` as a same-origin JavaScript
module. In Notes, import `WebSocketClient` from `/notes/websocket-client.mjs`
and use `auth: 'cookie'` with a session endpoint. The rooms page uses the same module.
[Shared browser client contract](../contracts/README.md#connect-a-browser-client)

### Bound WebSocket resources

Set a smaller per-process budget for a Notes environment with limited RAM.

```sh
DB3_NOTES_WEBSOCKET_LIMITS='{"maxConnections":8,"maxPendingMessages":4,"maxBufferedBytes":8192,"shutdownTimeoutMs":500}'
```

Set this variable on the web process. In a Rust app, pass `SocketLimits` in
`SocketOptions::limits`. Use `max_connections`, `max_pending_messages`,
`max_buffered_bytes` and `shutdown_timeout` with `Duration` for time settings.
A customized connection total uses the framework's public allowance unless
explicitly set.
[Shared limits and close codes](../contracts/README.md#bound-websocket-resources)

### Watch local session presence

Connect to `/ws/notes/session` in two signed-in tabs to receive your account's
local connection count and committed `notes.changed` messages. Use `presence`
and `on_presence` to read and observe counts, and `join` and `publish_members`
for controller-owned groups. Retain the listener and membership handles until
the socket cancellation signal fires.
[Shared Notes session contract](../contracts/README.md#watch-local-session-presence)

### Collaborate in a room

Open `/notes/rooms.html` after applying the Notes migrations. The lobby
accepts guests, the members room uses your session and the studio also
requires a grant from `POST /api/rooms/studio/join`. For the local demo,
the default code is `draw-together`. Set `DEMO_ROOM_CODE` to change it.

`WebSocketEndpoint` sets access and dispatches validated commands.
`WebSockets::join` grants live delivery after the history snapshot.
`WebSockets::publish_members` rechecks access for each recipient. Retain
the membership handle through the connection lifetime. The Notes store
locks the shared room row for writes and publishes chat and drawings
after commit. The web process holds cursors and tab presence.
[Shared room contract](../contracts/README.md#collaborate-in-a-room)

### Push results from a separate worker

Build `db3-demo` with `redis-queue` and start it with `--worker` and
`DB3_NOTES_REALTIME_URL`. Set `DB3_NOTES_REALTIME_TOKEN` on both roles. The
worker's `RemotePublisher` sends `preview.ready` after storing the receipt.
Subscribe on the owned note and fetch the result over HTTP. On `SIGTERM`
the worker stops claiming and drains active previews and their publication
attempts.
[Shared worker relay contract](../contracts/README.md#push-results-from-a-separate-worker)

### Connect a machine client

Set `DB3_NOTES_MACHINE_GRANT_FILE` on the web role for `/ws/notes/machine`.
Use `WebSocketEndpoint::token` to resolve a stable `WebSocketPrincipal` with
application-owned account claims. Use `ClosedContext::principal_id` for cleanup.
[Shared machine contract](../contracts/README.md#connect-a-machine-client)

### Read and update the inbox

After migrating Notes, sign in and use `GET /api/inbox`. Pass `noteId`
to open the inbox for a note you own. Create a fixed sample notice with
`POST /api/inbox/demo` and select the inbox, toast or banner presentation.
The [Rust inbox service](../packages/app/src/in_app/README.md) accepts scoped
messages and publishes committed changes to the recipient's group on `/ws/inbox`.
[Shared inbox contract](../contracts/README.md#read-and-update-the-inbox)

### Deliver while a notice is unread

Set `DB3_NOTES_NOTIFICATION_OUTBOX`, migrate and start `db3-demo --all`
on loopback. Submit a note to `POST /api/notifications/demo`. The
[notification worker](../packages/app/src/notifications/README.md)
drains claimed sends on `SIGTERM`. Use `--notification-once` for one
claim or `--worker` for a dedicated worker.
[Shared notification contract](../contracts/README.md#deliver-while-a-notice-is-unread)

### Send a Web Push notification

Build Notes with `web-push` and set `DB3_NOTES_WEB_PUSH=1`. Supply the
same `APP_KEY` and `APP_ORIGIN` to both roles. Migrate and sign in to
the web role. Save a note, then open **Device notifications** to enrol this
browser and queue a review notice.

```sh
cargo build --locked -p db3-demo --features web-push
./target/debug/db3-demo --migrate
./target/debug/db3-demo --web
# In a second terminal with the same settings
./target/debug/db3-demo --notification-once
```

Enable the `web-push` feature on `db3-app` and call
`Push::install_schema(&database)` from the app's migration command.
Construct `Push::new(database, &security, options)` with the app's security
key and a contact or app origin. Give the browser `push.public_key()` for
enrolment, then call `push.subscribe(&user.id, subscription, label)` from
the authenticated endpoint. Bind device removal to the same account.

```rust
let accepted = push.send(&user.id, Message {
	title: "Note ready".into(),
	body: "Open your saved note.".into(),
	href: Some("/".into()),
	tag: Some("notes".into()),
}, SendOptions::default()).await?;
```

Register `notifications::PushDriver` in the durable driver's `push` slot.
Select `NotificationChannel::Custom("push")` and implement `to_push()` to
apply notification preferences and the unread gate.
[Shared Web Push contract](../contracts/README.md#send-a-web-push-notification)

### Send an Intercom notification

Set `INTERCOM_ACCESS_TOKEN` and set `INTERCOM_ADMIN_ID` for direct messages.
Save a Notes account, then run the operator command with a JSON request.

```sh
./target/debug/db3-demo notes:intercom < notification.json
```

Construct `db3_app::intercom::Notifications` and await `send` for an event or
`send_message` for a direct message. A host that trusts a private TLS proxy can
pass a PEM root with `with_extra_ca`. Notes accepts that file through
`INTERCOM_EXTRA_CA_FILE`, resolves the saved account and confines action links
to its configured `APP_ORIGIN`.
[Rust adapter](../packages/app/src/intercom/README.md) ·
[Shared Intercom contract](../contracts/README.md#send-an-intercom-notification)

## Workflows

Configure worker and scheduler roles using the same app definitions. Job
handlers own idempotency for provider writes. `Flows` runs sequential
version 1 definitions. For version 2, `GraphCompiler` checks the definition,
`CompiledGraph::run_inline` previews it, and `DurableGraph` runs it through
the installed MariaDB queue with the same branch and join rules.
Use `DurableGraph::replay` to select the original snapshot or supply the
latest definition with the same flow ID.

### Configure a mail transport

Set `MAIL_TRANSPORT` and `MAIL_FROM`. Construct the app's sender with
`Mail::from_env(&Env::process(), Some(fallback))`.
[Shared mail settings](../contracts/README.md#configure-a-mail-transport)

### Send transactional mail

Use `DurableNotifications::send_record` for an immediate send with a history row.
[Shared mail contract](../contracts/README.md#send-transactional-mail)

### Preview metered usage

After migration, record and preview usage against `db3/billing.json`.

```sh
./target/debug/db3-demo notes:usage:start workspace worker worker.small 2026-12-01T00:00:00Z
./target/debug/db3-demo notes:usage:preview workspace 2026-12-01T03:00:00Z
```

[Rust metering API](../packages/app/src/billing/README.md) · [Shared metering contract](../contracts/README.md#preview-metered-usage)

### Collect metered invoices

Apply the Notes migration and record usage before closing a UTC billing
month. The local simulator uses a JSON file per operation and records the
amount and native invoice history in the Notes database.

```sh
DB3_NOTES_INVOICE_SIMULATION=1 ./target/debug/db3-demo notes:invoices invoice.json
```

[Shared invoice example](../contracts/README.md#collect-metered-invoices) · [Billing API](../packages/app/src/billing/README.md)

### Open Stripe billing

Configure the API key, then run the hosted setup, portal or close input.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./target/debug/db3-demo notes:invoices setup.json
```

[Shared Stripe contract](../contracts/README.md#open-stripe-billing)

### Buy a credit pack with Stripe

Run a configured pack purchase for an owner or a named wallet. The signed
Checkout callback grants the credits. Use `credit-purchases` to read history.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./target/debug/db3-demo notes:invoices pack.json
```

[Shared credit pack example](../contracts/README.md#buy-a-credit-pack-with-stripe)

### Buy a pack with a saved card

Pass an owner-scoped purchase key and reuse it to resume the same invoice.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./target/debug/db3-demo notes:invoices purchase.json
```

[Shared saved-card example](../contracts/README.md#buy-a-pack-with-a-saved-card)

### Start a billing plan

Select Notes Basic from the trusted console, or open Stripe Checkout for the
first month of Notes Pro. Use `plan` to read the active selection and
`set-plan` with `null` to cancel. Credits already issued last through their period.

```sh
DB3_NOTES_INVOICE_SIMULATION=1 ./target/debug/db3-demo notes:invoices select-plan.json
DB3_NOTES_INVOICE_PROVIDER=stripe ./target/debug/db3-demo notes:invoices checkout-plan.json
```

Verified payment activates Notes Pro and grants credits. Metered billing
starts on the corresponding UTC day in the following month. Set
`DB3_NOTES_PLAN_STARTED_FILE` on the web role to record the latest activation
through a post-commit listener.
[Shared plan inputs and behavior](../contracts/README.md#start-a-billing-plan)

### Check billing standing and spend

Use `account` to read the saved card and grace deadline. Run `spend` with a
signed monthly cost change to check a creation or resize.
[Shared billing policy example](../contracts/README.md#check-billing-standing-and-spend)

### Receive signed invoice events

Set `DB3_NOTES_STRIPE_WEBHOOK_SECRET` to enable the callback. Add
`DB3_NOTES_STRIPE_API_KEY` for Checkout, saved-card and reversal events.
[Webhook contract](../contracts/README.md#receive-signed-invoice-events)

### Run a Redis-backed queue

Enable `db3-app`'s `redis-queue` feature for independent jobs and connect
`RedisQueueDriver` to the application's Redis or Valkey prefix. Register
handlers on `RedisWorker` and call `run` with a shutdown signal. Notes'
transactional workflow and AI examples use the MariaDB queue.
Workers receive the saved payload unchanged.
[Rust Redis queue guide](../packages/app/src/queue/README.md#run-a-redis-backed-queue) ·
[Shared Redis queue contract](../contracts/README.md#shared-redis-queue)

### Generate a background job

Run `./target/debug/db3-demo queue:make-job ReviewSavedNoteJob`. Include the
generated module from `src/jobs/` and add its `definition()` to the app's
`jobs` list. In the framework workspace, the command uses `apps/demo`.
Implement the handler and rebuild before dispatch.
[Shared generation contract](../contracts/README.md#generate-a-background-job)

### Dispatch a job from the console

Enable `DB3_NOTES_WORKSPACE_SUMMARY=1` before submitting a summary.

```sh
cargo run -p db3-demo -- queue:dispatch demo.refresh-workspace-summary '{}' --queue=notes-scheduled --tries=3
cargo run -p db3-demo -- --workspace-summary-once
```

The receipt identifies the delivery. `--delay` takes seconds. The payload is
a JSON object and defaults to `{}`.

[Rust producer command reference](../packages/app/src/queue/README.md#dispatch-a-job-from-the-console) · [Shared dispatch contract](../contracts/README.md#dispatch-a-job-from-the-console)

### Declare jobs in a feature app

Add a `JobDefinition::new("refresh", 1).handle(refresh_labels)` to the crate's
`AppDefinition`. The callback receives `JobContext` with its delivery and
application services. The installed worker resolves the app namespace and
payload version from the catalogue.

Build and install the feature. Queue its name, such as `note_labels.refresh`,
on `default` for the Notes worker. Select other queues with `queue:work`.
Add a `ScheduleDefinition` to `schedules` for recurring delivery.
Use `scheduler:list` to find the installed schedule and
`scheduler:run note_labels.refresh` to queue an extra delivery.

[Rust app reference](../packages/app/src/apps/README.md) · [Shared app job contract](../contracts/README.md#declare-jobs-in-a-feature-app)

### Configure job retries

From a Notes handler with the workspace summary enabled, submit a delivery
with its own backoff and retry window.

```rust
use db3_app::apps::AppPath;
use db3_app::queue::{BackoffStrategy, DispatchRequest, RetryBackoff};
use serde_json::json;
use std::time::Duration;

let mut request = DispatchRequest::new(AppPath::new("demo")?, "demo.refresh-workspace-summary", 1, json!({}));
request.queue = "notes-scheduled".into();
request.max_attempts = 4;
request.backoff = Some(RetryBackoff {
	strategy: BackoffStrategy::Exponential,
	initial_seconds: 6.0,
	max_seconds: 24.0,
	jitter: true,
});
request.retry_for = Duration::from_secs(3600);
let id = queue.dispatch(request).await?;
```

The worker ends delivery when another retry would miss the deadline.
`JobOutcome::Defer` preserves the attempt budget. Set `retry_for` on
`retry_failed` for a new deadline. Apply `Queue::expand_retry_policy_schema`
before upgrading workers on an existing queue.
[Shared retry contract](../contracts/README.md#configure-job-retries)

### Inspect failed deliveries

`cargo run -p db3-demo -- queue:failed --limit=25` lists recent failures as
JSON. Enable `redis-queue` for Redis. Authorized application code can use
`queue.failed_jobs(25).await?` to read full MariaDB records.
[Shared failure contract](../contracts/README.md#inspect-failed-deliveries)

### Replay a failed queue job

After repair, call `retry_failed` with the authorized owner and failure ID.

```sh
cargo run -p db3-demo -- queue:retry "$FAILED_JOB_ID" --tries=3 --delay=60
```

```rust
let replacement_id = queue.retry_failed(&owner, &failed_id, RetryOptions {
	queue: Some("notes-repair".into()),
	max_attempts: Some(3),
	..RetryOptions::default()
}).await?;
```

`JobRecord::retry_of` links the replacement to its original failure.
[Shared queue replay contract](../contracts/README.md#replay-a-failed-queue-job)

### Chain queue jobs

Supply the expected count and run one step at a time. Correct a failed check
before replay. On Redis, completing a step releases its successor in the same operation.

```sh
cargo run -p db3-demo -- queue:chain-summary 3
cargo run -p db3-demo -- queue:work --once --queue notes-summary-chain
```

[Shared chain contract](../contracts/README.md#chain-queue-jobs)

### Batch queue jobs

`queue:batch-summary 3` queues a check and summary independently. Run a worker
on `notes-summary-batch`.
[Shared batch contract](../contracts/README.md#batch-queue-jobs)

### Cancel a waiting delivery

Use the delivery ID returned by `queue:record-summary`. Cancellation
preserves the input and earlier attempts. Retry the same Redis delivery ID
if the history update fails.

```sh
cargo run -p db3-demo -- queue:cancel-delivery DELIVERY_ID
```

For Redis, enable the `redis-queue` Cargo feature.

[Shared cancellation contract](../contracts/README.md#cancel-a-waiting-delivery)

### Prune recorded job history

After migrating Notes, run the cleanup command. It prints the count of expired runs.

```sh
cargo run -p db3-demo -- queue:prune-runs
```

[Shared retention contract](../contracts/README.md#prune-recorded-job-history)

### Queue a Notes preview

Set `DB3_DEMO_DATABASE_URL` for the demo, then start it with a private Redis
or Valkey URL and a dedicated prefix.

```sh
DB3_NOTES_QUEUE_URL=redis://127.0.0.1:6379 \
DB3_NOTES_QUEUE_PREFIX=notes_dev \
cargo run --locked -p db3-demo --features redis-queue
```

Submit `POST /api/notes/{id}/previews` with the signed-in session and
configured origin. Read the returned ID at `GET /api/notes/{id}/previews/{preview}`.
The worker reads the saved note and retains its preview for ten minutes.
Use `DB3_NOTES_QUEUE_WORKERS=0` on an HTTP producer paired with a separate
Notes process using the same database, Redis URL and queue prefix.
[Shared preview request and response](../contracts/README.md#notes-queued-preview)

### Replay a Redis queue failure

After correcting the cause of a failed preview, point the queue console at
the Redis URL and prefix used by the Notes preview worker. Use the failed
delivery's ID and read the replacement through the same owner-scoped preview
route. The original failure remains available for inspection.

```sh
QUEUE_DRIVER=redis QUEUE_REDIS_URL="$DB3_NOTES_QUEUE_URL" \
QUEUE_REDIS_PREFIX="$DB3_NOTES_QUEUE_PREFIX" \
cargo run --locked -p db3-demo --features redis-queue -- queue:retry "$FAILED_JOB_ID"
```

Use `--queue`, `--delay` or `--tries` to select a destination queue, initial
delay or new attempt budget. `driver.retry_failed` exposes the same operation
through the optional Redis adapter.

[Rust Redis queue reference](../packages/app/src/queue/README.md#replay-a-retained-redis-failure) · [Shared Redis replay contract](../contracts/README.md#replay-a-redis-queue-failure)

### Run child workflows

Set `DurableGraph::with_flow_resolver` to look up current child definitions by
name. A `flow.run` step waits for the child's outputs. Its `nested_run_id` links
to a child whose `parent_run_id` and `parent_step` identify the caller. A
`flow.start` step returns `runId` as soon as the detached run is accepted. Use
the child's input names as the step's `config` keys. A child's final failure
follows the waiting step's `error` exit when one exists. Call
`DurableGraph::check_definition` before saving source in your catalogue to
report unresolved names and invalid input keys.
[Shared Notes child flows](../contracts/fixtures/notes-child-flows.json)

```rust
let service = DurableGraph::new(queue, compiler, options)?
	.with_flow_resolver(move |name| {
		let definition = catalogue.get(&name).cloned();
		async move { definition.ok_or(FlowError::Missing) }
	});
```

[Workers](../packages/app/src/queue/README.md) ·
[Scheduling](../packages/app/src/scheduler/README.md) ·
[Flow contracts](../packages/app/src/flows/README.md)

Set `DB3_NOTES_FLOW_FILE=../contracts/fixtures/note-intake.flow.json`
when launching the Rust demo from this directory. Send
`POST /api/notes/{id}/workflow-preview` with its session and matching Origin.
Send `{}` for a private preview or `{"visibility":"summary"}` for a summary
from the configured demo provider. The `output` object uses the saved note.

Use `cargo test --workspace --locked` with a disposable
`DB3_TEST_DATABASE_URL` for the full Rust test suite. Use the
[shared runner](../contracts/README.md) for the exact edition
compatibility cases.

### Run a queue worker from the console

Point the console at the Redis prefix used by the Notes preview producer.
Run a one-shot check with the Redis feature and the Notes database configured.

```sh
QUEUE_DRIVER=redis QUEUE_REDIS_URL="$DB3_NOTES_QUEUE_URL" \
QUEUE_REDIS_PREFIX="$DB3_NOTES_QUEUE_PREFIX" \
cargo run --locked -p db3-demo --features redis-queue -- queue:work --queue=notes-previews --once
```

Use `--queues` for a comma-separated list or `--queues='*'` for discovery.
`--exclude-queues` removes exact names. Without an explicit selection, the
worker uses its `DB3_QUEUES` profile, then `QUEUE_NAME` or `default`. An empty
profile requires an explicit selection. Use `--pool=previews,preview-repair`
to run both checked-in pools in one process. Use a single pool with `--once`.
The continuous worker drains its admitted attempts on shutdown.

[Shared worker contract](../contracts/README.md#run-a-queue-worker-from-the-console)

### Run a MariaDB worker from the console

Check one delivery against the migrated database with workspace summaries enabled.

```sh
QUEUE_DRIVER=database cargo run --locked -p db3-demo -- queue:work --queue=notes-scheduled --once
```

Use `--queues`, `--exclude-queues` or `--queues='*'` to select queues.
`--pool=summaries,summary-repair` starts two pools. Omit `--once` for continuous
claims and graceful draining.

Give the web role `DB3_NOTES_REALTIME_TOKEN`. Give each separate producer
and worker the same token and `DB3_NOTES_REALTIME_URL` pointing to the web
role's `/_internal/realtime/publish` endpoint. The worker receives
data-free wakeups through the sibling `/_internal/realtime/queue` stream.
A replacement stream triggers a fresh check of durable work.

With `DB3_NOTES_QUEUE_PUSH_ONLY=1`, idle workers wake on commit signals and
stored deadlines. Use this mode once all producers signal after commit.
The default also checks at the configured interval for older producers.

[Shared MariaDB worker contract](../contracts/README.md#run-a-mariadb-worker-from-the-console)

### Recover from a database outage

The continuous worker and catch-up scheduler back off for up to four seconds
between failed connection attempts. The combined Notes role resumes queued work
and scheduled occurrences when MariaDB returns.
[Recovery case](../contracts/README.md#recover-from-a-database-outage)

### Configure a worker pool

The Notes launcher declares `db3_app::queue::WorkerPool` values with queue
selection, slot count, an optional `Duration` interval and `stagger`.

```sh
QUEUE_DRIVER=database cargo run --locked -p db3-demo -- queue:work --pool=summaries,summary-repair --name=notes-worker --interval=500 --max-jobs=2
```

Set `WorkerPool::max_jobs_per_tick` and use `worker.with_name(command.name)`
in an embedded host. Apply queue migrations before reading
`queue.worker_records(Duration::from_secs(90)).await?`. Inspect `concurrency`,
`active_jobs`, `processed` and `failed` in the observation.

[Shared worker settings](../contracts/README.md#configure-a-worker-pool)

### Run combined or separate roles

For migrated Notes with `DB3_NOTES_WORKSPACE_SUMMARY=1` and `QUEUE_DRIVER=database`,
run HTTP and the two-slot summary pool together.

```sh
DB3_NOTES_WORKER_POOLS=summaries ./target/debug/db3-demo --all
```

For separate roles, run the web and worker commands in separate processes.
`scheduler:keep` queues the next occurrences once and exits.

```sh
./target/debug/db3-demo --web
./target/debug/db3-demo scheduler:keep
./target/debug/db3-demo queue:work --pool=summaries
```

[Shared process contract](../contracts/README.md#run-combined-or-separate-roles)

### Notes webhook

Set `DB3_DEMO_DATABASE_URL` for a dedicated local demo database as above and
choose a value for `NOTE_INTAKE_TOKEN` in your server environment.

```sh
DB3_NOTES_WORKFLOW_WEBHOOKS=1 \
DB3_NOTES_FLOW_FILE=../contracts/fixtures/note-intake.flow.json \
cargo run --locked -p db3-demo
```

The optional host loads the graph at startup and uses the demo's existing
worker. The scheduled heartbeat settles abandoned final deliveries. To embed
the reusable host, register `flow_webhook_routes` against the application router
and supply settings to `DurableGraph::with_environment`.
[Request and response contract](../contracts/README.md#notes-webhook)

### Notes hosted form

The same launch option serves form triggers declared in the workflow file.
Open `/_db3/flows/note-intake/intake/form` in the running demo. Send a note to
start the private workflow. In a custom app, mount `flow_form_routes` with
`GraphFormHost::new` and the application's durable graph service.
[Hosted form contract](../contracts/README.md#notes-hosted-form)

### Schedule a queued job

Declare the calendar next to the installed app's versioned job. During release,
initialize the queue and scheduler schemas.

```rust
app.schedules.push(
	ScheduleDefinition::every_minutes("workspace-summary", "refresh", 1, 15)?,
);
```

Create a `QueuedScheduler` from the runtime, its queue and
`runtime.active_apps().schedule_bindings()`. Call `keep().await?` at worker
startup and wrap that worker with `scheduler.bind_worker(worker)` using an
`Arc<QueuedScheduler>`. Use `run_now("notes.workspace-summary")` for an extra
run and inspect the referenced queue job for its outcome.
A schedule targeting a `JobDefinition::recorded` job uses its installed
factory to save a run before the worker claims it.
[Rust scheduler reference](../packages/app/src/scheduler/README.md) ·
[Shared queued schedule contract](../contracts/README.md#schedule-a-queued-job)

### Resolve a local scheduled time

Resolve a user's local date and time in the selected IANA timezone before
saving a one-off schedule. Pass `TimeDisambiguation::Reject` to reject skipped
or repeated times. Choose `Earlier`, `Later` or `Compatible` if the application
allows it.

```rust
use db3_app::scheduler::{calendar_date_in_timezone, resolve_local_datetime, TimeDisambiguation};

let zone = "America/New_York";
let instant = resolve_local_datetime("2026-11-01T01:30", zone, TimeDisambiguation::Later)?;
let day = calendar_date_in_timezone(instant, zone)?;
```

```sh
cargo run --locked -p db3-demo -- notes:resolve-local-time 2026-11-01T01:30 America/New_York later
```

The command reports `2026-11-01T06:30:00Z` and the local calendar day
`2026-11-01`. It needs no application database.
[Local scheduled time contract](../contracts/README.md#resolve-a-local-scheduled-time)

### Operate the Notes schedule

Set `DB3_NOTES_WORKSPACE_SUMMARY=1`, migrate and save a note for the hourly
summary to count.

```sh
cargo run --locked -p db3-demo -- scheduler:list
cargo run --locked -p db3-demo -- scheduler:run demo.workspace-summary
cargo run --locked -p db3-demo -- --workspace-summary-once
cargo run --locked -p db3-demo -- scheduler:history --limit=1 --status=succeeded
```

The summary uses delayed delivery on `notes-scheduled`. The heartbeat uses
catch-up. Offline removal retires waiting runs for removed jobs.

Run `queue:record-summary` to retain a count. The same job accepts
`queue:dispatch demo.record-workspace-summary '{"tenantId":"notes-workspace"}' --queue notes-scheduled`.
Run `queue:work --once --queue notes-scheduled` to save the result in MariaDB.
[Notes scheduler operator contract](../contracts/README.md#operate-the-notes-schedule)

### Notes scheduled workflow

Set `DB3_NOTES_FLOW_FILE=db3/flows` and `DB3_NOTES_WORKFLOW_WEBHOOKS=1` for web,
worker and console. Restart after edits. The optional `note-intake.flow.json`
supplies the inline preview.

Use `scheduler:list` and `scheduler:run flows.note-intake.daily`.
Use `scheduler:run` again after fixing a failed start to create a fresh receipt.
`scheduler:history` keeps outcomes after queue cleanup.
Run `queue:work --queue=notes-workflows` continuously.
In a custom app, install the resolver, configure `DurableGraph::with_scheduled_flows`
with the start job and definitions, then call `keep_schedules()`.
[Scheduled workflow contract](../contracts/README.md#notes-scheduled-workflow)

### Edit workflow definition files

Use `FileGraphDefinitionStore` from `db3_app::flows::graph` to open the
application's version 2 source directory. Read a flow by ID, then pass its
returned revision when saving the updated JSON value. Set `create_only` to
create a definition only if the ID is absent.

```rust
let files = FileGraphDefinitionStore::new(directory);
let saved = files.write(draft_json, GraphDefinitionWriteOptions {
	expected_revision: Some(revision),
	..Default::default()
})?;
```

On `FlowError::Revision`, reload the graph before retrying. The returned
revision identifies the saved file, and name changes retain the original
path. Use a blocking task for file operations in an async handler.
[Shared file definition contract](../contracts/README.md#edit-workflow-definition-files)

### Open the Notes Workflow Designer

Set `DB3_NOTES_WORKFLOW_WEBHOOKS=1` and point `DB3_NOTES_FLOW_FILE` to
the app's workflow directory, such as `db3/flows`. Set `APP_ADMIN_USER_ID`
to an existing account with a verified email. Use `APP_ADMIN_EMAIL` to
pin the verified address if desired.

Sign in as that administrator and open `/notes/workflows` within 15 minutes
of signing in. The editor shows blocks registered by this Notes host and
saves version 2 files in the workflow directory. Reopen a flow after a
revision conflict. A saved form edit is available on the next request.
Restart the workflow roles to register changes to the schedule catalogue.
[Shared Workflow Designer contract](../contracts/README.md#open-the-notes-workflow-designer)

### Inspect and replay Notes workflow runs

In the Workflow Designer, choose **Test run**, enter the workflow inputs and
select **Start run**. A worker executes the saved version. Choose **Refresh
runs** to see its progress. The Runs tab lets you search by run ID or input and
filter by status. Open a run to see the saved graph, step attempts and timeline.

**Replay original** uses the accepted definition. **Replay latest** uses the
current file with the same flow ID. Both reuse the saved inputs and create a
new run linked to the earlier one. The Runs API can replay the original even
after the workflow file is withdrawn.
[Shared run contract](../contracts/README.md#inspect-and-replay-notes-workflow-runs)

### Run an agent in a workflow

Set `DB3_NOTES_FLOW_FILE=db3/flows` with durable workflows enabled. In the
Notes Workflow Designer, open **Triage a note** and start a test run. The
`agent.run` step asks `note-review` to classify the note and count its words.
Refresh the run to see the selected branch and the linked agent conversation.
[Shared agent workflow contract](../contracts/README.md#run-an-agent-in-a-workflow)

### Recover an expired job

The default worker reclaims expired deliveries even after a final try.
An ordinary handler error ends delivery when the attempt budget is spent.
Deliberate backpressure still defers the job and restores its try.

Set `DispatchRequest::fail_on_expired_final_attempt` to end an abandoned
final attempt. `GraphQueueOptions` exposes the same flag for workflows.
Use `JobDefinition::recover_exhausted` to settle related application
state idempotently before the worker records the failed delivery. Run
`Queue::initialize` during upgrade maintenance to add the stored policy.
Previously accepted jobs retain their expiry rule and receipts.
[Rust queue guide](../packages/app/src/queue/README.md#outcomes-timeouts-and-panic-handling)

## Cloud

### Configure application logs

Set `PLATFORM_LOG_FILE` and `PLATFORM_LOG_FORMAT=json`.
Use `input.with_secret_input(true)` in a described action to hide the route's
request body.
Use `App::configure_logging_with_transports` for per-destination levels. Set
`DB3_NOTES_LOG_DIRECTORY` to try the Notes journal and
`DB3_NOTES_NOTIFICATION_OUTBOX` for local error mail.
[Logging settings and request correlation](../contracts/README.md#application-logging)

### Check application readiness

Notes `/health` returns 200 for `ok` or `degraded` and 503 for `unhealthy`.
Protected 503s carry a support reference.

```rust
host.health().register_async("database", move || {
	let database = database.clone();
	async move {
		sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(database.executor()).await
			.map(|_| db3_app::health::Status::Healthy)
			.map_err(|_| "Notes database is unavailable.".into())
	}
})?;
db3_app::http::register_health_route(&mut router)?;
```

[Readiness contract](../contracts/README.md#application-readiness)

### Inspect a database queue

In Cloud's **Developer** tab, open the jobs process and select a queue's failed count.
[Cloud queue contract](../contracts/README.md#inspect-a-database-queue)

### Inspect reverse proxy routes

Use `db3_app::network::parse_nginx_routes` to read upstreams and server
locations. Notes reports routes and upstream roles from standard input.

```sh
printf 'server { location / { proxy_pass http://notes:3000; } }' | cargo run --locked -p db3-demo -- notes:proxy-routes
```

[Proxy route contract](../contracts/README.md#inspect-reverse-proxy-routes)

### Run release roles locally

Configure a dedicated MariaDB database with `DB_HOST`, `DB_PORT`, `DB_USER`,
`DB_PASSWORD` and `DB_DATABASE`, or supply `DB3_DEMO_DATABASE_URL`. Set
`APP_ORIGIN` to the browser address. The web process binds to `HOST` and `PORT`
independently. Apply the schema before starting either runtime role.

```sh
cargo build --locked -p db3-demo
export APP_ORIGIN=http://127.0.0.1:3002 HOST=127.0.0.1 PORT=3002
target/debug/db3-demo --migrate
target/debug/db3-demo --web
```

Start `target/debug/db3-demo --worker` in a separate
process when the web role accepts queued work. Prepared roles use the existing
schema and let you register an account through Notes. The seeded launcher uses
a dedicated loopback `db3_rust_demo_` database and runs without arguments.

The Cloud profile uses the same roles in the non-root image built from `Dockerfile`.
The image uses two Cargo build jobs by default. For a smaller local builder,
use `docker build --build-arg DB3_BUILD_JOBS=1 .`.
Cloud sets the application origin, listener, MariaDB credentials and `APP_KEY`.
Use an HTTPS origin for public traffic. Private Cloud releases can use the
internal HTTP origin assigned to the service. The profile mounts the `local`
attachment disk at `/storage/local` so files survive replacement.
The shared image case verifies worker completion and retained attachments on
Linux ARM64 and emulated AMD64.
[Rust release profile](../db3.app.json)
[Shared release cases](../contracts/README.md#cloud-release-roles)

Cloud's folder packer excludes Cargo output marked by `CACHEDIR.TAG`.
Deploy from the project root to build the release from its source.

### Open in Dock

Build and migrate Notes with the commands above. Save the application settings
in `.env`, choose **Add project** with this folder and start `web` and `worker`.
The profile runs `./target/debug/db3-demo` locally. Open **Agents** to list, run
and resume agents, review saved messages and inspect the latest provider request.
[Dock project profile](../contracts/README.md#dock-project-profile)

### Open in Studio

The local check builds the library, binaries and test targets with active
Notes tests. The cross-edition suite runs the separate fixture-only targets
with their disposable services and contract data.

Open a Cloud environment in Studio on a runner configured for Rust. The same
profile builds Notes with Cargo, applies its migrations and starts `web` and
`worker`. Run checks in Studio to rebuild and exercise the new preview with its
private development database. [Studio development contract](../contracts/README.md#studio-development-profile)

### List a release's agents

Run `target/debug/db3-demo --agents-list` to write the version 1 JSON catalogue.
Use `store.describe_agents(&specs)` for file and code declarations. Add any
existing programmatic agents with `AgentDescription::code` and assemble the
list with `AgentCatalog::new`. The profile runs the listing as its own release job.
[Agent catalogue contract](../contracts/README.md#list-a-releases-agents)

### Expand a schema before replacing the runtime

Mark a reviewed compatible asset with `Migration::expand`. Notes `--migrate`
uses `AppManager::expand` when the prepared release and its durable work support
it. For a newer installed feature, run `target/debug/db3-demo apps:expand note_labels`
from the new release before replacing either role.

Prepare the baseline with a compatibility-aware release. Keep the API,
dependencies, jobs and schedule bindings compatible. Restart a verified earlier
`--web` or `--worker` binary on the expanded schema if necessary. Run approved
contract migrations through offline installation after draining the roles.

If expansion is interrupted, `apps:list --json` reports the target as
`expandingTo`. Leave the serving roles running. Inspect and complete the
affected SQL, then use the target build to run
`apps:repair APP MIGRATION_ID CHECKSUM --applied` and `apps:expand APP`.
[Shared expansion contract](../contracts/README.md#expand-a-schema-before-replacing-the-runtime) · [App expansion reference](../packages/app/src/apps/installation/README.md#expand-a-schema-before-replacing-the-runtime)

### Retire storage across releases

Save the current table snapshot in `before.json`, then remove the field from
`db3/tables`. The retirement plan keeps its storage and makes a required
column optional when new writes would otherwise need to supply it.

```sh
cargo run -p db3-demo -- db:table-plan before.json 20261213000002_retire_review_body --retire
cargo run -p db3-demo -- --migrate
```

Commit the returned `artifact` in `db3/table-migrations` before migrating.
Save its `snapshot` as `retired.json`. Deploy the retirement release and
drain earlier processes that use the old field. Then plan the physical removal.

```sh
cargo run -p db3-demo -- db:table-plan retired.json 20261213000003_drop_review_body --drop-retired
```

Commit the cleanup artifact and apply it with `--migrate`. The database requires
the earlier retirement step for upgrades. Fresh installs can apply both.
[Shared retirement contract](../contracts/README.md#retire-storage-across-releases)

### Reverse an authored app migration

Use the installed release and drain and stop its web and worker roles. For a
Notes release with a reviewed down asset authored before installation,
withdraw the feature and explicitly authorize the reversal.

```sh
./target/debug/db3-demo apps:uninstall demo
./target/debug/db3-demo apps:rollback demo --allow-contract
./target/debug/db3-demo apps:install demo
```

Review which data the reversal removes. If interrupted, inspect the schema
and the exact migration ID and checksum for owner `demo` in
`db3_app_migrations`. Use `apps:repair demo MIGRATION_ID CHECKSUM --rolled-back`
after verifying the reversal, or `--restored` after verifying a restoration to
the applied schema. Reinstall once the resulting history is clear.
The bundled Notes assets have no authored reversal. The CLI uses the same
operator commands as the starter and its disposable rollback fixture.
[Rust app reference](../packages/app/src/apps/installation/README.md#reverse-an-authored-app-migration) · [Shared authored reversal](../contracts/README.md#reverse-an-authored-app-migration)

## AI

### Configure coding tools

From the app root, run `./target/debug/db3-demo db3-agents --update` to refresh
its framework block. Use `--instructions` to read the installed Rust guide.
[Shared guidance contract](../contracts/README.md#configure-coding-tools)

### Add your own AI key

Set `DB3_DEMO_AI_MODE=live` and `OPENAI_API_KEY` in the server environment
to use OpenAI. Set `OPENAI_MODEL` to override `gpt-4.1-mini`, or
`OPENAI_BASE_URL` to use a trusted endpoint override. Set `DB3_AI_CA_FILE`
to a PEM CA bundle for an internal HTTPS provider. Notes uses the simulated
provider by default.

Compose tools and providers on `Ai`. The application validates tool inputs
and enforces permissions. Saved runs retain requests, attempts and cost data.
[Rust AI service guide](../packages/app/src/ai/README.md) ·
[Shared provider credentials contract](../contracts/README.md#add-your-own-ai-key)

### Configure AI provider failover

Set `AI_PROVIDER_CHAIN=openai,openrouter` on web and worker processes.
Give each account its own key. Set `OPENROUTER_MODEL` for the backup's
default model.
Use `AI_PROVIDER_DISABLED` to remove a provider from the selected order.
Incomplete entries are skipped. Direct text and structured calls use
Responses-capable providers. Ordinary agent turns can also use the registered
Chat Completions providers.

Availability, quota and throttle failures can move a call to the next
eligible account before any assistant output is visible. Authentication,
invalid requests and context-limit failures stop the attempt. A running
agent keeps its selected provider for tool follow-ups.

In your own app, pass ordered `Provider` instances in `AiOptions.providers`.
Use `AiOptions.auxiliary_provider` to supply the separate OpenAI account for
embeddings and images when it is outside the text chain.
[Rust provider reference](../packages/app/src/ai/README.md#provider-calls) ·
[Shared provider failover contract](../contracts/README.md#configure-ai-provider-failover)

#### Select providers for a call or agent

Set `DB3_NOTES_SUMMARY_PROVIDERS` or `DB3_NOTES_ASSISTANT_PROVIDERS` to
give that Notes feature an ordered, server-owned selection. Each entry names
a configured provider and can pin a model. Leaving the setting blank uses the
app's order. An empty array selects OpenAI.

Set `TextGenerationOptions.providers` for a direct call or apply
`Agent::with_providers` to an agent. Configure the available connections in
`AiOptions.providers` and the app's default order in
`AiOptions.provider_selection`.

```rust
let choices = vec![
	ProviderChoice { provider: "openrouter".into(), model: Some("your-summary-model".into()) },
	ProviderChoice { provider: "openai".into(), model: Some("your-backup-model".into()) },
];
let options = TextGenerationOptions { providers: Some(choices.clone()), ..Default::default() };
let assistant = assistant.with_providers(Some(choices));
```
[Shared provider selection contract](../contracts/README.md#select-providers-for-a-call-or-agent)

#### Set a provider inactivity limit

Use `provider.with_inactivity_timeout(Duration::from_secs(90))?` on an
`HttpProvider`. Notes reads `DB3_NOTES_AI_INACTIVITY_TIMEOUT_MS`.
[Shared provider contract](../contracts/README.md#set-a-provider-inactivity-limit)

#### Use hosted web search

Set `DB3_NOTES_WEB_SEARCH_MAX_CALLS=3` on the web and queue workers to
enable three hosted actions per response for the Notes assistant. Give the
assistant a Responses-capable provider. Saved replies include URL annotations
from the provider. The usage endpoint keeps the known search charges if
the model or another hosted action is unpriced.

If a worker exits while reading a saved note, a replacement can resume the
turn using the recorded search receipts. It needs the same provider
connection, credentials and model. Removing that connection or changing its
credentials stops the interrupted turn and preserves the recorded spend.

Pass `HostedTool::WebSearch { search_context_size: SearchContextSize::Low, max_calls: 3 }`
to `Agent::with_hosted_tools` in your own app.
[Shared hosted search contract](../contracts/README.md#use-hosted-web-search)

#### Search a reference file collection

Set `DB3_NOTES_FILE_SEARCH_STORE` on web and workers to a vector store
all Notes users may read. Pass `HostedTool::FileSearch` to
`Agent::with_hosted_tools` with the authorized stores and limits.
Notes saves file citations and resumes on the same OpenAI account and model.
[Shared file search contract](../contracts/README.md#search-a-reference-file-collection)

### Coordinate provider capacity

Run `db3-demo --migrate`. Set `DB3_AI_RATE_LIMIT_SCOPE` to a stable, non-secret
account name on each web and queue process for that provider account. All
processes for that scope use the same MariaDB database. The adapter learns
available requests and tokens from provider headers. Queued turns wait for
the reported reset with their retry budget intact.

In your own app, construct `ProviderRateLimiter::new(database, scope)` after
`AiStore::install`. Attach it with `HttpProvider::with_rate_limiter`. The
adapter tracks text, embeddings and image generation separately.
OpenAI image models use local defaults for missing capacity fields. Tracked
calls save the response quota headers as a private request audit snapshot.
[Rust AI reference](../packages/app/src/ai/README.md#coordinate-provider-capacity) ·
[Shared provider capacity contract](../contracts/README.md#coordinate-provider-capacity)

### Reserve provider budget

Implement `HttpProviderBudget` and attach it with
`HttpProvider::with_provider_budget(Arc::new(policy))` before registering
the connection. The hook borrows the selected model, endpoint, outbound
JSON and trusted `CallContext`. Return an `HttpBudgetReservation` to add
a hold, optional replacement JSON and a deadline. Return an error to deny
dispatch.

Implement idempotent settlement in `HttpBudgetHold`. The framework reports
post-call bookkeeping failures through `AiEvent::SettlementDeferred` and
preserves paid output. For an application with custom provider adapters,
`AiOptions.budget` accepts a policy based on normalized provider attempts.
[Rust AI reference](../packages/app/src/ai/README.md#reserve-provider-budget) ·
[Shared provider budget contract](../contracts/README.md#reserve-provider-budget)

#### Budget Notes provider requests

Migrate with `db3-demo --migrate`. Set the same `DB3_NOTES_AI_OUTPUT_BUDGET`
on web and workers with an HTTP provider to cap output tokens per note.
Set `DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS` from 1 to 120. The default is 120.

Run `db3-demo notes:provider-budget:reconcile HOLD_ID OUTPUT_TOKENS`
with verified usage for an uncertain or expired pending hold. Repeats
return the recorded amount. Recovery prevents a second provider call
for the saved turn.
For an older pending hold without a deadline, stop the original caller and obtain
its final provider count before running
`db3-demo notes:provider-budget:recover-legacy HOLD_ID OUTPUT_TOKENS`.
[Shared Notes budget workflow](../contracts/README.md#budget-notes-provider-requests)

### Spend AI credits

Save a wallet operation to `credits.json`. After migration, run
`./target/debug/db3-demo notes:credits credits.json`.
[Rust credit API](../packages/app/src/billing/README.md#prepaid-wallets) · [Input examples and credit contract](../contracts/README.md#spend-ai-credits)

#### Refill a monthly allowance

Await `credits.set_allowance` with a wallet and its credit count. Set
`CreditAllowance.anchor` to follow the customer's renewal date and
`CreditAllowance.prorated` to prorate its first grant.
[Shared monthly allowance contract](../contracts/README.md#refill-a-monthly-allowance)

#### Refill a wallet automatically

Select a pack with `set-auto-top-up`. Set `DB3_NOTES_INVOICE_PROVIDER=stripe`
and the Notes Stripe API key on roles that spend or settle credits.
[Shared top-up example](../contracts/README.md#refill-a-wallet-automatically)

#### Charge a queued agent run

Set `DB3_NOTES_AI_CREDITS=1` on Notes web and workers. Fund the owner's
`note:<id>` wallet in bucket `ai`. Set `DB3_NOTES_AI_MAX_CREDITS_PER_RUN`
to cap each run. Attach `QueuedCredits` with `QueuedAgentRegistry::with_credits`.
Set the cap with `QueuedCredits::with_max_per_run`. Failed and stopped runs
settle saved usage, including when a replacement worker recovers the run.
[Queued credit contract](../contracts/README.md#charge-a-queued-agent-run)

#### Charge a direct agent run

Attach `AgentCredits` with `Agent::with_credits` and use a durable `AiStore`.
Notes uses the same wallet and run cap for direct and queued turns.
[Direct credit contract](../contracts/README.md#charge-a-direct-agent-run)

#### Charge provider calls made by tools

Pass the tool's `ToolContext.call` to `Ai::generate_text` with the parent and
root request IDs intact. Clear `conversation_id` to use a separate transcript.
With Notes AI credits enabled, `summarise_saved_note` uses the admitted note's
actor and scope and settles through the parent receipt.
[Paid tool contract](../contracts/README.md#charge-provider-calls-made-by-tools)

#### Finish cleanup with an empty wallet

Use `AgentCredits::with_starts_without_credits` for trusted cleanup. The saved
work still accrues a charge. Run `./target/debug/db3-demo notes:handoff OWNER NOTE [QUEUE_KEY]`
with Notes AI credits enabled.
[Handoff contract](../contracts/README.md#finish-cleanup-with-an-empty-wallet)

#### Check the account allowance

Set `DB3_NOTES_AI_ACCOUNT_ALLOWANCE=1` and fund `notes-ai` in bucket `ai`.
Configure `AiOptions::allowance` and set a trusted `CallContext::usage`.
Suspended accounts fail new admission. Running calls can finish settlement.
[Account allowance contract](../contracts/README.md#check-the-account-allowance)

### Track direct AI conversations

Summarise a saved note as text or as structured output with next steps. Pass
its conversation ID to group independent calls.

Use `Ai::generate_text_with_options` for plain text or
`Ai::generate_structured_with_options` with a named JSON Schema. Pass the
trusted owner and scope in `CallContext` and the feature label in
`TextGenerationOptions`. Set `untracked` for a transient call.
[Rust AI reference](../packages/app/src/ai/README.md#track-direct-ai-conversations) ·
[Shared direct generation contract](../contracts/README.md#track-direct-ai-conversations)

### Search saved AI conversations

Call `AiStore::list_past_conversations` or `read_past_conversation` with a
`ConversationReader`, `ConversationFamily` and `ConversationReadPolicy`.
[Shared history contract](../contracts/README.md#search-saved-ai-conversations)

### Use earlier conversations in an agent

Set `DB3_NOTES_PAST_CONVERSATIONS=3` on Notes web and workers. In your own
agent, call `with_past_conversations` with `AgentPastConversations` and `recent: 3`.
[Shared agent history contract](../contracts/README.md#use-earlier-conversations-in-an-agent)

### Generate embeddings and illustrations

Set `DB3_NOTES_EMBEDDING_MODEL` or `DB3_NOTES_IMAGE_MODEL` to enable
generation. Save a vector with `retainResult: true`. Illustrations enter
the note's private attachments.

In your own app, use `Ai::generate_embedding_with_options` with
`EmbeddingOptions { retain_result: true }` and `AiStore::retained_embedding`
to resume. Implement `GeneratedImageStore` and pass it to
`Ai::generate_image_with_storage` to save bytes and keep the returned reference.
[Rust AI reference](../packages/app/src/ai/README.md#retain-an-embedding-or-store-a-generated-image) ·
[Shared Notes generation contract](../contracts/README.md#generate-embeddings-and-illustrations)

### Prepare embedding passages

Preview an owned note's passages, then generate or recover a selected
embedding. Passages carry exact text, UTF-16 offsets, headings and token counts.

In your own app, call `chunk_embedding_text(text, options)` and pass the
selected `passage.input` to `Ai::generate_embedding`. Run preparation of large
documents on the application's CPU lane.
[Shared passage contract](../contracts/README.md#prepare-embedding-passages)

### Find related notes

Configure a 1,536-component model and apply the Notes migrations. Send a
retained `requestId` to `/embedding-index` to index a note, or to `/related`
to rank matches for the same owner and model. `maxDistance` is inclusive.
Use zero for exact cosine matches. Tied matches sort by note ID.

In your own app, declare the field with `VectorField::new(1536)`, add a trusted
owner predicate and call `where_vector_similar_to` with the field, a `Vec<f32>`
and `VectorSimilarityOptions`. Read scores with `record.vector_distance("distance")`.
[Rust vector query reference](../packages/app/src/db/README.md#query-native-vectors) ·
[Shared related-notes contract](../contracts/README.md#find-related-notes)

### Write and open a versioned workspace file

POST `{"path":"reports/brief.md","content":"# Launch brief"}` to
`/api/note-workspaces/{workspace}/files` with the owner session and Origin.
Keep `link` for the file and `version` to pin a revision.

Use `media.library_for` for the authorized scope in your own app.
Call `media.store_item_version` with an absolute library path, MIME type,
reader, byte limit and optional disk name. Call `media.find_item_version`
with the item ID and an optional revision before opening the managed file. Import `view_link`
and `parse_view_link` from `db3_app::views`. Notes serves active content as
a private download.

Use `media.delete_versioned_item(&library, item_id).await` to release the
path and hide every revision before removing its bytes. Retry failed cleanup
by the original ID. A new write at that path gets a new link.
[Shared workspace file contract](../contracts/README.md#write-and-open-a-versioned-workspace-file)

#### Write files from a queued workspace agent

Queue the request with the owner's session and Origin. Run the Notes worker
and read the run receipt. Reuse its `conversationId` to ask for a revision.
The file list's `writtenBy` identifies the writer.

Bind `FileViewKind::new(media, scope)` to an authorized `FileViewScope`.
Pass `files.tools()` and `files.instructions(context)` to the agent.
Use `FILE_VIEW_RESULT_BYTES` for `AgentOptions::max_tool_result_bytes`.
The file write takes its run from `ToolContext`.

Web edits use `store_item_version`. Agents write receipts with
`store_item_version_with` and reopen them with `recover_item_version`.
[Shared queued file contract](../contracts/README.md#write-files-from-a-queued-workspace-agent)

#### Generate an image in a workspace

Set `DB3_NOTES_WORKSPACE_IMAGE_TOOL=1` on web and workers to let the
workspace agent save a private PNG version under `/generated`.
[Shared image tool contract](../contracts/README.md#generate-an-image-in-a-workspace)

### Run a browser computer check

Open a loopback Notes page in a dedicated browser session. Start with a
screenshot, then use viewport coordinates and check the final page.
The application owns the browser and the approval policy.
[Shared browser computer contract](../contracts/README.md#run-a-browser-computer-check)


### Run a file-defined agent

The Note Review sample uses `db3/agents/note-review/agent.json` and
`instructions.md`. Read it with `FileAgentStore::new("db3/agents").read("note-review")`.
Call `stored.bind(ai, &context, &registered)` with the app's AI service,
trusted JSON context and named tools. Register `db3_demo::NoteWordCount`
for this sample. Run with the trusted `CallContext` and an `AiStore` to save history.
Use `format_agent_files(definition_json, instructions)` to prepare both files
and their revision for a Git editor.
[Rust example with MariaDB](../apps/demo/tests/defined_agents.rs) ·
[Shared file agent contract](../contracts/README.md#file-defined-notes-agent)

### Extend an agent in code

Notes declares an `AgentSpec` with `from: Some("note-review".into())`. Bind it
with `note_review_spec().bind(&store, ai, &values, &registered).await?`.
The instruction builder receives the rendered file prompt and trusted values.
The tool selector receives registered tools named by the file. Notes keeps
only the word-count tool. A new binding reads the current file revision and
inherits fields the spec leaves unset.
[Notes policy](../apps/demo/src/agent_catalog.rs) ·
[Shared override contract](../contracts/README.md#extend-an-agent-in-code)

### Give an agent a scoped app route

Use `route_tools` with `db3_app::ai::app_agent_tools` inside an agent, or
`route_mcp` for MCP. Bind fixed parameters from the verified caller
and invoke the same application action.
[Shared scoped tools contract](../contracts/README.md#give-an-agent-a-scoped-app-route)

### Use agent skills

Set `DB3_NOTES_ASSISTANT_SKILLS=design-direction` on web and worker roles.
For your own agent, select guides from `built_in_skills()` or create them
with `skill_from_files`. Pass the merged selection from `merge_skills`
to `Agent::with_skills`. The agent lists descriptions and reads selected
files through `skill_open`.
[Shared skill contract](../contracts/README.md#use-agent-skills)

#### Prepare a coding workspace

Use `workspace_skills(&workspace, None).await?` to discover project guides.
Pass the merged selection to `install_skills(&workspace, &skills, cache_path).await?`.
For an interrupted publication, call `recover_skills_installation(&workspace, cache_path).await?`
with exclusive cache access. The app implements `SkillWorkspace` over its runner.
[Shared workspace contract](../contracts/README.md#prepare-a-coding-workspace)

### Save or remove an agent

Use `FileAgentStore::new("db3/agents")`. Pass the revision from `store.read(name)`
to `store.write(definition_json, instructions, Some(revision))` or
`store.remove(name, revision)`. Pass `None` to `write` to create an agent.
After an interrupted edit, stop workspace writers and call `store.recover(name)`.
[Shared editing contract](../contracts/README.md#edit-an-agent)

### Register queued agent constructors

Install the same constructor and model names in the web and worker roles.
The worker restores the request and checks current resource access.

```rust
registry.register_constructor::<QueuedNoteAssistant>("NoteAssistant", restore_assistant)?;
let receipt = queue.submit_registered("NoteAssistant", &assistant, prompt, files, context, key).await?;
```

[Rust reference](../packages/app/src/ai/queued_constructor.rs) ·
[Shared queued agent contract](../contracts/README.md#register-queued-agent-constructors)

### Run an agent from the console

```sh
cargo run -p db3-demo -- agents:run note-review --message "Count the words in one two" --context '{"language":"Welsh"}'
```

The command uses the configured provider and migrated database. It writes live
JSON lines and returns a `conversationId`. Pass it as `--conversation` with the
same trusted context to continue.
In your own executable, use `ConsoleInvocation::parse`, resolve the requested
agent with `FileAgentStore::bind_agent`, and call `Agent::stream_console`.
[Console run contract](../contracts/README.md#run-an-agent-from-the-console)

### Preview an agent request

```sh
cargo run --locked -p db3-demo -- notes:handoff-preview OWNER NOTE
```

Use the saved note's owner and ID. In your app, call
`agent.preview_request(message, context).await?` with trusted context.
[Shared request preview contract](../contracts/README.md#preview-an-agent-request)

### Build an agent's model input

Use `Agent::with_input_builder` to compose model input from trusted data and
`AgentInputContext`. Use `InputItem::UserContent` for ordered
user text and images. Copy `compacted` to `use_compacted_history` when
preserving the provider's opaque history.

```sh
cargo run --locked -p db3-demo --features image-processing -- notes:handoff-preview OWNER NOTE --image=FILE_ID
cargo run --locked -p db3-demo --features image-processing -- notes:handoff OWNER NOTE QUEUE_KEY --image=FILE_ID
```

[Shared input builder contract](../contracts/README.md#build-an-agents-model-input)

### Prepare a queued agent and approve its output

Implement `QueuedRunHooks::before` and install it with `QueuedAgentRegistry::with_hooks`.
Attach approval with `Agent::with_after_final_output`. Return a JSON object
to retain `AgentResult::output_metadata` and read it on the owned root.
[Shared lifecycle contract](../contracts/README.md#prepare-a-queued-agent-and-approve-its-output)

### Observe a queued workspace agent

Implement `QueuedRunHooks::open` and return a `QueuedAttemptScope`.
Observe its events, check the result in `complete` and release resources with `Drop`.
[Shared workspace lifecycle](../contracts/README.md#observe-a-queued-workspace-agent)

### Edit workspace files with an agent

Set `DB3_NOTES_CODING_ROOT` and run
`cargo run -p db3-demo -- agents:run note-file-editor --message "Update release.md"`.
Set `DB3_NOTES_SHELL_RUNNER` to an absolute executable path to enable commands.
In an app, register `CodingFileEditor::new` with the disk and
`CodingShell::new` with the workspace runner. Add `CodingPlan` for plans.

The agent registers `running_command` alongside its shell. At the first
30-second check-in the model can wait for new output or stop the command.
A turn owns its commands and cleans up any still running when it ends.
The operator's runner must restrict commands and filesystem access.
[Command limits and runner setup](../packages/app/src/ai/README.md#run-commands-with-a-coding-agent) ·
[Shared coding tool contract](../contracts/README.md#edit-workspace-files-with-an-agent)

#### Inspect workspace images

Ask the Notes agent to inspect `shot.png`. With `image-processing`, register
`CodingImageViewer::new` with a workspace reader.
[Shared image contract](../contracts/README.md#inspect-workspace-images)

### Build a defensive security review agent

Attach a redacted UTF-8 report to a private note. Send a bodyless
`POST /api/notes/{id}/attachments/{fileId}/security-review` from the signed-in origin.
The receipt links the findings to the attachment and its SHA-256.
[Rust agent](../apps/demo/src/security_review.rs) ·
[Shared review contract](../contracts/README.md#build-a-defensive-security-review-agent)

### Notes AI conversation

Ask a question about an owned note using
`POST /api/notes/{id}/conversation`. Send the returned `conversationId` in
the next question. Use the history route to reload the exchange after a
restart. The demo uses its simulated provider by default.
[Shared request and history contract](../contracts/README.md#notes-ai-conversation)

For a custom app, install `AiStore` and supply it when composing `Ai`.
Call `Agent::run` with a trusted `CallContext` populated from the authenticated
user and selected resource. Set `conversation_id` to resume. Use
`AiStore::messages` for the owned conversation's saved history.
[Rust AI service guide](../packages/app/src/ai/README.md#agents-and-conversations)

#### Inspect AI usage

Read `/runs/{requestId}/usage` under the owned Notes conversation. The response
shows provider calls, reported token subtotals and the known USD cost.
`completeCostUSD` is null when any call has an unknown cost, or when no calls occurred.
Use `AiStore::run_usage_summary` from a custom application with its trusted
`CallContext`.

OpenAI estimates come from the packaged text, embedding and image rates.
OpenRouter and xAI supply billed cost in their response usage. The summary uses
the stored costs for the measured requests. Set `AiOptions::pricing` to an
app-owned catalog, or set it to `None` to disable catalog estimates.

Implement `QueuedRunHooks::settle` for an application charge after the
provider result is durable. Use the run ID as the idempotency key in your
ledger. A retry resumes settlement from the saved output.
[Shared usage contract](../contracts/README.md#inspect-ai-usage)

#### Queue a turn

The demo uses `QueuedAgentRegistry` to register its Notes job inside the
installed app definition. Its worker checks the persisted actor and scope,
then offers the model a read tool for the selected note. Custom apps bind
`QueuedAgents` to the installed queue job and use `submit` for acceptance and
`AiStore::queued` for an owner-authorized read.
[Shared queued conversation contract](../contracts/README.md#queue-a-turn)

#### Stop a conversation

The demo authorizes the saved note and calls `AiStore::stop` with the
trusted user and note scope. A worker in a separate process observes the stored
writer fence and cancels its active provider request. Send a new question
with a fresh submission key to continue the conversation.
[Shared stop contract](../contracts/README.md#stop-a-conversation)

#### Steer a conversation

Call `QueuedAgents::steer` with the registered agent, message, trusted
`CallContext` and idempotency key. Install the AI schema and construct
`QueuedAgents` in each host that runs the agent. Rust checkpoints guidance
before model calls. The transaction that settles the turn uses the app's
installed queue to accept each unread message as a follow-up.

For **Send now**, post to `/api/notes/{noteId}/conversation/{conversationId}/interrupt`
with the same session and origin after steering. `AiStore::interrupt`
returns `interrupted: false` if all guidance has already been read.
A successful handoff preserves queued work and ends the active request with
`agent_interrupted`.
[Worker callbacks and handoff](../packages/app/src/ai/README.md#interrupt-a-turn-for-a-waiting-message) ·
[Shared steering contract](../contracts/README.md#steer-a-conversation)

The replacement resumes the turn under a new lease. If the provider result
was finalized, it resumes settlement with the saved output. For an older job
with final-expiry settlement enabled, the replacement ends the abandoned
turn and hands off unread guidance. Finalized output remains available in
a blocked run for reconciliation.
[Expired worker recovery](../contracts/README.md#recover-an-expired-worker-attempt)

#### Attach an image to an AI turn

Upload a raster image to the selected note with its image content type.
Send its managed ID in `files` when asking, queuing or steering. Notes calls
`run_with_files`, `submit_with_files` or `steer_with_files` and installs a
scoped `UserImageResolver`. Keep the `image-processing` feature enabled and
expand the AI schema before accepting file IDs in web and worker processes.
[Shared image request](../contracts/README.md#attach-an-image-to-an-ai-turn)

#### Attach a document to an AI turn

Upload a document with its content type and send the managed ID in `files`.
Notes installs a scoped `UserFileResolver` and looks up a receipt through
`Media::provider_file_id` before streaming private bytes to its Responses
provider. Apply `--migrate` before starting the new binaries. The API and
worker profile also accepts document turns.

The default Notes build also enables `document-images`. For Word documents
it sends private body pictures in first-use order with their alternative text
and nearby words. Run the additive media installation on upgrade before the
web or worker process handles these files.
[Word picture limits](../packages/app/src/ai/README.md#include-pictures-from-word-files) ·
[Shared document request](../contracts/README.md#attach-a-document-to-an-ai-turn)

#### Read spreadsheet rows in an AI turn

Attach a CSV, TSV or XLSX file. Notes supplies `Agent::with_attached_rows`
with an `AttachedRowsReader`. Runs with conversation attachments offer
`read_attached_rows` so the assistant can read later pages.
The default build includes workbook parsing. Enable `spreadsheet-xlsx`
when building an API or worker profile that needs XLSX support.
[Shared spreadsheet tool](../contracts/README.md#read-spreadsheet-rows-in-an-ai-turn)

#### Compact a long AI conversation

Apply `--migrate` and set `DB3_NOTES_COMPACT_AFTER_TOKENS` for the configured
Responses model in both roles. A custom agent can call
`Agent::with_compaction_threshold` with a nonzero token count. Its
`HttpProvider` can supply a default with the same builder method.
[Shared compaction contract](../contracts/README.md#compact-a-long-ai-conversation)

#### Inspect conversation context

Set `DB3_NOTES_CONTEXT_WINDOW_TOKENS` to the verified capacity of `DB3_AI_MODEL`.
Read the owned conversation's `context` for the last reported input and
compaction activity. In a custom host, call `HttpProvider::with_context_window`
for the exact model. Read `AiStore::conversation` with a trusted actor and scope
or receive `AiEvent::ContextChanged` from a live run.
[Shared context contract](../contracts/README.md#inspect-conversation-context)

#### Read a saved conversation snapshot

Apply the current Notes schema. Call
`store.snapshot(agent_name, id, &context, ConversationPage::default()).await`
with the note owner's trusted context. Pass the returned `older` as the next
page's `before`. Use `ConversationView::Status` for lifecycle and context alone.
[Shared snapshot contract](../contracts/README.md#read-a-saved-conversation-snapshot)

#### Notify the user about a conversation

Set `DB3_NOTES_AGENT_ATTENTION=1` on the web and worker after migration.
Install an `AttentionDelivery` through `AiStore::set_attention_delivery`
to give your app the saved occurrence. The `notify_user` tool saves a note
for the current turn. Open the linked chat to read its inbox notice.
[Conversation attention contract](../contracts/README.md#notify-the-user-about-a-conversation)

#### Reconnect to a running conversation

Notes configures `AiStore::with_observer` so its HTTP adapter can use streamed
provider events when available. The observer forwards display events through
the authorized Notes socket. Set the private relay for a separate worker and
fetch the saved snapshot after each successful subscription.
[Shared reconnect contract](../contracts/README.md#reconnect-to-a-running-conversation)

#### Use the Notes assistant in the browser

Choose **Ask about this note** on a saved note. The page keeps its current
conversation in the URL and uses `AiStore::list_conversations` through the
Notes API to reopen other saved conversations. The standalone page is embedded
in both builds. In an API-and-worker build, open
`/notes/assistant.html?note={id}` with the note owner's session.
[Shared browser contract](../contracts/README.md#use-the-notes-assistant-in-the-browser)

#### Recover from the context limit

On a failed Notes run, check `error.code` for `context_length_exceeded`.
Use `AiError::is_context_limit_exceeded` in a foreground Rust handler. The
durable queue treats this refusal as terminal. A new question can continue
the saved conversation under its original owner and scope.
[Shared recovery contract](../contracts/README.md#recover-from-the-context-limit)

## Authentication and Security

Use the application auth service for persisted identities, revocable sessions
and request-local authorization. Password fields keep the existing value
active until a replacement is saved.

```rust
use db3_app::security::ScryptPasswordHash;

let hashes = ScryptPasswordHash::default();
let encoded = hashes.hash(password).await?;
let matches = hashes.verify(attempt, &encoded).await?;
```

Use the same authenticated context for encryption and decryption.
[Authentication](../packages/app/src/auth/README.md) · [Security](../packages/app/src/security/README.md)

### Prepare an application key

Run `./target/debug/db3-demo security:ensure-key` in the Notes project.
Web and workers use the saved `APP_KEY`.
[Shared key contract](../contracts/README.md#prepare-an-application-key)

### Store encrypted model settings

Declare `Field::new("settings", EncryptedJsonField::new(security)).selected_by_default(false)`.
Read it in an authorized service with `model.query(&database).includes("settings")?`.
Assign `Value::Null` to clear an optional value. For allowlisted request rules,
set `include_hidden` in `RequestPolicy`.
[Encrypted field contract](../contracts/README.md#store-encrypted-model-settings)

### Activate a workspace feature

Stop the Notes roles and run `./target/debug/db3-demo apps:install workspace_notes`
after the host migration.

With a signed-in session, send `POST /api/note-workspaces` and
`{"name":"Research notes"}`. Use the returned `workspace.id` for `{organization}`.
Enable the feature with `PUT /api/note-workspaces/{organization}/plugin` and
`{"active":true}`. In **Installed apps**, select **Research notes** and open
**Memo**. You can also read or save it through
`/api/note-workspaces/{organization}/memo`.

The feature uses `AppManifest::plugin` and the runtime's `Plugins` service.
The host checks ownership before reading or changing scoped availability.
Each workspace starts off. Turning the feature off preserves its memo.
[Rust app reference](../packages/app/src/apps/installation/README.md#activate-a-workspace-feature) · [Shared scoped activation contract](../contracts/README.md#activate-a-workspace-feature)

### Email a workspace memo

Use a workspace key to send a saved memo to its owner. [Workflow](../contracts/README.md#email-a-workspace-memo)

### Extend the account model

Use `IdentityModel::define` and `RecordBehavior` on `AuthOptions.identity_table`.
Apply it with `with_identity_model` and migrate the fields. Notes saves
preferences through `identity_record`. Bind other Auth tables with
`with_persistence_tables` before preparing migrations.
[Identity model contract](../contracts/README.md#extend-the-account-model)

### Extend the provider model

Attach a `RecordBehavior` to the model from `ProviderModel::define`. Bind it
with `with_provider_model` and load app fields through `provider_record`.
[Provider model contract](../contracts/README.md#extend-the-provider-model)

### Extend the session model

Add a `RecordBehavior` to the model from `SessionModel::define`. Bind it with
`with_session_model` and load app fields through `session_record`.
[Session model contract](../contracts/README.md#extend-the-session-model)

### Extend the recovery model

Attach a `RecordBehavior` to `PasswordResetModel::define` and bind it with
`with_password_reset_model`. Read authorized proofs with `password_reset_record`.
[Recovery model contract](../contracts/README.md#extend-the-recovery-model)

### Extend the two-factor model

Attach `RecordBehavior` to `TwoFactorModel::define` and bind it using
`with_two_factor_model`. Load app fields through `two_factor_record`.
[Two-factor model contract](../contracts/README.md#extend-the-two-factor-model)

### Store private password fields

```rust
let password = Field::new("password", PasswordField::default().min_length(16).length(320))
	.column("review_hash")
	.required();
```

Verify through the bound `PasswordState`. Blank input cancels a pending change.
[Private password contract](../contracts/README.md#store-private-password-fields)

### Use an application password verifier

Implement `db3_app::security::PasswordHash` and configure Auth with
`auth.with_password_hash(Arc::new(provider)).await?` at startup. Configuration
prepares a credential for unknown-account checks. The provider can verify
earlier credentials alongside the db3 scrypt format written by account flows.
[Shared password verifier contract](../contracts/README.md#use-an-application-password-verifier)

### Limit failed password sign-ins

Notes suspends password sign-in after 20 failures for 15 minutes. Set
`AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS` and `AUTH_PASSWORD_SUSPENSION_DURATION_MS`
or configure the service's `AuthOptions` and `with_password_suspension_duration`.
[Suspension contract](../contracts/README.md#limit-failed-password-sign-ins)

### Change a signed-in password

In **Signed-in devices**, enter both passwords. Sign in again when prompted.

```rust
let changed = auth.change_password_provider(&user, &current_password, &password).await?;
```

Auth revokes the account's prior sessions and outstanding proofs on commit.
[Shared password-change contract](../contracts/README.md#change-a-signed-in-password)

### Issue a session from verified authentication

Issue a bearer from server code after verifying the saved account.

```rust
let cutoff = chrono::DateTime::parse_from_rfc3339("2042-04-05T12:23:45Z")?.to_utc();
let issuer = auth.with_session_expiry(Some(cutoff))?;
let issued = issuer.create_token(&verified_user, TokenOptions {
	user_agent,
	..Default::default()
}).await?;
```

`with_session_expiry(None)` omits expiry. Set `TokenOptions::expires_in`
for a relative lifetime. Apply Notes migrations before issuing fixed
deadlines from an upgraded release. In Notes,
`DB3_NOTES_RENEW_SESSION_ON_PASSWORD_CHANGE=1` uses `change_password_and_create_token`.
[Shared session issuance contract](../contracts/README.md#issue-a-session-from-verified-authentication)

### Recover a password

Set `DB3_NOTES_RECOVERY_OUTBOX` to a private local directory before running
`cargo run -p db3-demo`. The demo installs the recovery table and starts its
durable queue worker. Send a same-origin `POST /api/password/forgot` with
`{"email":"developer@example.test"}`. Each valid address gets HTTP 202.
The worker writes a mode `0600` JSON file containing `to`, `token` and
`expiresAt` for a known account.

Use `Auth::create_password_reset_token` with the identity resolved by the
application's trusted recovery workflow. Deliver the token privately and
honour its expiry. The demo accepts the proof at `POST /api/password/reset`
and uses `Auth::reset_password` to replace the credential and revoke the
account's sessions. Sign in again with the replacement password.
In the browser, choose **Forgot password?**, then **I have a reset code**.
[Shared recovery contract](../contracts/README.md#notes-password-recovery)

### Set a recovery link deadline

```rust
let proof = auth.create_password_reset_token_with_expiry(
	&user,
	PasswordResetExpiry::Lifetime(chrono::TimeDelta::minutes(15)),
).await?;
```

Use `PasswordResetExpiry::Deadline` for a UTC timestamp. Pass the same policy
to `create_password_reset_token_in_transaction_with_expiry` for queued delivery.
`AuthOptions::reset_lifetime` sets the default. Apply the Auth migrations to
preserve previously issued proof deadlines.
[Recovery deadline contract](../contracts/README.md#set-a-recovery-link-deadline)

### Recover a password through mail

Set `DB3_NOTES_RECOVERY_PROVIDER` to `resend` or `mailgun` and leave
`DB3_NOTES_RECOVERY_OUTBOX` unset. Use the loopback settings under Workflows
and keep `APP_KEY` the same for the web and worker
processes. Apply migrations with `cargo run -p db3-demo -- --migrate`. Use
`cargo run -p db3-demo -- --recovery-once` to process one available delivery.

The worker calls `Auth::create_password_reset_token_in_transaction` when
it seals the pending message. It calls `Auth::is_password_reset_token_usable`
before delivery. Open the email link and paste the code. Set `APP_ORIGIN`
on the worker to the browser-facing origin.
[Shared mail recovery contract](../contracts/README.md#recover-a-password-through-mail)

### Manage sign-in providers

Register a verified provider with `Auth::register_provider` before serving
Notes. The demo can select its Google verifier with `GOOGLE_AUTH_CLIENT_ID`.
The shared test configures a simulated external verifier and uses the real
provider and session tables.

Use `GET /api/auth/providers` to list settings, then sign in again before
linking or removing a method. `POST /api/auth/providers/{provider}` adds
a verified external method and `POST /api/auth/providers/password` takes
a new password. `POST /api/auth/sign-in/{provider}` signs in using the
verified subject. Use the returned provider ID with
`DELETE /api/auth/providers/{id}`. The last method stays available.
[Shared provider contract](../contracts/README.md#notes-sign-in-providers)

### Declare sign-in providers

Declare the enabled methods at startup. Use stable names for verified
links. Omitting or disabling a method closes that sign-in path and
preserves its saved links and existing sessions.

```rust
let google = if client_ids.is_empty() {
	ProviderConfig::Disabled
} else {
	ProviderConfig::Google(GoogleOptions { client_ids, ..Default::default() })
};
let auth = auth.with_provider_registry(ProviderRegistry::from([
	("password".into(), ProviderConfig::Password(Some(PasswordSuspensionPolicy::default()))),
	("google".into(), google),
]))?.with_provider_registration_policy(move |email| email != reserved_admin_email);
```

Use `auth.configured_providers()` to inspect the enabled names. To delegate
password sign-in, supply `ProviderConfig::Driver` at `password` with an
application-owned verifier. `authenticate_password` and `issue_token_for_password`
pass the submitted credentials to that driver. Auth still owns the account
link, session and second-factor check. The external system owns password changes.

Notes enables Google when trusted client IDs are configured.
The policy receives the canonical email before provider sign-up. Notes
reserves `APP_ADMIN_EMAIL` for host provisioning.
[Shared provider declaration contract](../contracts/README.md#declare-sign-in-providers)

### Configure Google sign-in

Set `GOOGLE_AUTH_CLIENT_ID`. Add trusted IDs with `GOOGLE_AUTH_CLIENT_IDS`
and restrict Workspace access with `GOOGLE_AUTH_HOSTED_DOMAIN`. Send the
Google credential to `POST /api/auth/sign-in/google`. To compose a host,
pass `GoogleAuthProvider::new(GoogleOptions { .. })` to the Auth registry.
[Shared Google sign-in contract](../contracts/README.md#configure-google-sign-in)

### Persist verified provider metadata

Run `cargo run -p db3-demo -- --migrate` before starting the updated roles.
Auth saves the verified link profile. Read `Identity.email_verified_at`
and `avatar_url` for the account's own email proof and avatar.
[Shared metadata contract](../contracts/README.md#persist-verified-provider-metadata)

### Set up two-factor sign-in

Set a persistent `APP_KEY` before launching `cargo run -p db3-demo`.
The demo installs the Auth table and gives its existing AES-GCM service
to `Auth::set_two_factor_security`.

Sign in, then send `POST /api/account/two-factor/start`. Open the returned
`uri` in an authenticator app and send its code to `/api/account/two-factor/confirm`.
Save the ten recovery codes privately. For later password or provider sign-in,
pass the returned `twoFactor` value as `challenge` to `POST /api/login/two-factor`
with a fresh authenticator or recovery `code`. Success sets the usual cookie.
[Shared two-factor contract](../contracts/README.md#notes-two-factor-sign-in)

### Register and use a passkey

Set `DB3_NOTES_PASSKEYS=1`, a persistent `APP_KEY`, and the exact browser
`APP_ORIGIN`. Use HTTPS or HTTP on localhost. Apply the schema with
`cargo run -p db3-demo --features passkeys -- --migrate` and serve Notes
with `cargo run -p db3-demo --features passkeys -- --web`. For a browser
build with default features disabled, enable `passkeys,vue-ssr`. Sign in,
open **Passkeys**, and select **Add passkey**. The same page lists, renames,
and removes credentials. Use **Sign in with a passkey** on the sign-in form.

Hosts enable `db3-app`'s `passkeys` feature and call
`Auth::set_passkey_security` with `PasskeySettings` and the existing host
`Security`. `Auth::issue_token_for_passkey` consumes the verified assertion
and inserts the ordinary session in the same database transaction.
[Shared passkey contract](../contracts/README.md#notes-passkeys)

### Manage signed-in devices

Sign in to Notes and open **Signed-in devices**. The list marks the current
session. Sign out another device or select **Sign out everywhere** to end
all sessions for the account, including the current one.

```rust
let sessions = auth.tokens_for(&user).await?;
let devices: Vec<_> = sessions.iter().map(|session| session.to_session_data()).collect();
```

Run `cargo run -p db3-demo -- --migrate` before starting the updated roles.
`auth.current_token_id()` identifies the calling session within the auth scope.
[Shared device session contract](../contracts/README.md#manage-signed-in-devices)

#### Reuse bearer checks in a request

Use `auth.run(future).await` to open a scope when building a custom HTTP
adapter. The framework router and Notes session routes already open one.
[Bearer scope contract](../contracts/README.md#reuse-bearer-checks-in-a-request)

### Merge two accounts

Ask the person to confirm which account survives and sign in to both accounts.
Use the sessions issued after any required authenticator steps. Supply the
application's data transfer through the connection passed to `move_data`.

```rust
auth.merge_users(&source.user.id, &destination.user, MergeUsersOptions {
	sessions: Some(MergeSessions {
		source_token: &source.token,
		destination_token: &destination.token,
		max_age: Duration::from_secs(15 * 60),
	}),
	move_data: Some(Box::new(|connection, from, into| Box::pin(async move {
		sqlx::query("UPDATE notebooks SET owner_id=? WHERE owner_id=?")
			.bind(into)
			.bind(from)
			.execute(connection)
			.await?;
		Ok(())
	}))),
}).await?;
```

Match `AuthError::ProviderLinked` to identify the conflict in a trusted host.
Keep the existing source ID private and request its sign-in.

Set a persistent `APP_KEY`, sign in to the account to keep and open **Merge
accounts**. Verify the source using its password or linked Google account,
complete any authenticator step and confirm the two accounts shown. The
confirmation expires after five minutes. The API also accepts two completed
sign-ins within 15 minutes. The demo moves private workspace file libraries
along with the source account's notes.
[Account merge contract](../contracts/README.md#merge-two-accounts) ·
[Notes browser flow](../contracts/README.md#merge-two-notes-accounts-in-the-browser)
