# Comparable Rust application

This is a real reusable `demo` app with a Vue interface and the same module,
model, HTTP action, queue-job and scheduled-job contracts as a packaged app.
The web host, eight concurrent asynchronous worker slots, and scheduler share
one application definition. Workers can run from the same built application
against the same database on another machine.

The application exercises sign-in and revocable sessions, field-composed notes,
SQL ownership, AI tool calls and durable AI records, queued summaries, media
uploads and private downloads, inbox/mail notifications, versioned flows,
serialization, validation, events, logging, and authenticated live updates.
Mail is written to local previews. AI defaults to an explicitly labelled,
deterministic **demo provider**, so running the application makes no paid calls.
HTTP provider adapters are exercised by independent localhost fixture tests.

The default build uses local storage, memory cache, Vue SSR, raster processing
with AVIF, and XLSX spreadsheet pages. Enable `redis-cache`, `redis-queue` or
`s3-storage` for the relevant
runtime adapter.

## Build the API and worker

```sh
cargo build --locked -p db3-demo --no-default-features
cargo tree --locked -p db3-demo --no-default-features -e normal
```

This build serves the authenticated Notes API, health, and recovery link
page and runs the same worker and migration roles. Use `--features vue-ssr`
to add the browser workspace at `/` or `--features image-processing` to add
reconstructed image uploads and variants to the media service. Use
`--features image-avif` for AVIF as well. CSV and TSV
row tools work in this build. Add `--features spreadsheet-xlsx` to read
Excel workbooks in the API or worker role. The release Dockerfile builds the
default browser profile.

## Launch an isolated local demo

Set `DB3_DEMO_ADMIN_URL` to a local MariaDB test account permitted to create and
drop databases, then run:

```sh
python3 apps/demo/run.py --port 3002
```

The launcher builds the Rust executable offline, creates a uniquely named demo
database and data directory, forwards stop signals, and removes only those owned
resources on exit. Open `http://127.0.0.1:3002` and choose **Enter demo workspace**.
If Cargo dependencies are not cached yet, run `cargo fetch --locked` once first.
Use `--binary /path/to/db3-demo` to launch an existing build.
The demo account is `demo@example.test` / `demo-workspace-password`.
Stopping the launcher resets this isolated demonstration. To retain data, run
`cargo run -p db3-demo` with `DB3_DEMO_DATABASE_URL` pointing to your explicitly
created local `db3_rust_demo_*` database and set `DB3_DEMO_DATA_ROOT`.

For shared note counts, set `DB3_NOTES_CACHE_URL` and
`DB3_NOTES_CACHE_NAMESPACE` on every replica and start with
`cargo run -p db3-demo --features redis-cache`. Start the first process on
the fresh schema before launching peers of the same installed release.
[Rust edition cache setup](../../docs/EDITION.md#use-a-shared-redis-cache)

## Run the Notes release

The prepared `--web` role serves the account form and uses the configured
`APP_ORIGIN` for sign-in and live updates. Run `--migrate` first and start
`--worker` against the same database. The root release profile configures
these processes and the persistent attachment disk for Cloud.
[Release setup](../../docs/EDITION.md#run-release-roles-locally)

## Vue SSR without duplicate UI implementations

`client/app.js` is the single Vue rendering tree used for both server HTML and
browser hydration. The optional `db3-ssr-vue` adapter executes the prebuilt Vue
server bundle in isolated QuickJS contexts inside bounded Rust blocking slots.
It has explicit memory, execution, input, output and admission limits. No Node
server is needed to run the demo. Browser/server state is request-local and
hydration data is safely escaped by the core SSR service.

Prebuilt assets and their Vue MIT license are included. Rebuild them from an
existing Vue3/esbuild installation with:

```sh
DB3_FRONTEND_MODULES=/path/to/node_modules node apps/demo/client/build.mjs
```

The source TypeScript framework is not modified or built by this application.
The Vue and server-renderer versions in that installation must match.

## Explicit live AI mode

Set `DB3_DEMO_AI_MODE=live`, `DB3_AI_BASE_URL`, `DB3_AI_MODEL`, and
`DB3_AI_API_KEY` before launching to select a compatible Responses provider.
This explicitly enables real provider calls and possible charges. The local
verification and default demo run use the deterministic provider only.

The demo is a functional composition example, not a performance-parity claim
against a production application. Benchmark results require comparable live providers,
payloads, database state and service capabilities.
