# db3 application framework for Rust

[Install the 0.1 Developer Preview](docs/EDITION.md#getting-started)

An independent Rust implementation of db3's application framework. TypeScript is
a read-only behavior reference. Services live under `packages/app/src/{service}`,
keep contracts and their own `tests/` folders, and share one host `App`. Axum and
Vue rendering live in optional adapter crates.

```text
packages/
	app/          App composition and reusable framework services
	http-axum/    Buffered/streaming HTTP and WebSocket transport
	ssr-vue/      Bounded embedded JavaScript adapter for Vue SSR
	pure/         Small environment-independent helpers
apps/
	demo/         Comparable Vue application using actual framework services
	starter/      Server/CLI/worker host with reusable nested Hello apps
```

The runtime includes concrete fields/records/transactions/soft deletion, safe app
installation/uninstall/rollback, auth, durable async queue/scheduling, cache,
storage/media, mail/inbox/notifications, AI providers/agents/conversations, flows,
validation/serialization, logging/devtools, authorized WebSockets and Vue
SSR/hydration. Full TypeScript feature parity remains work; see
[PORTING.md](PORTING.md) and the [interface overview](docs/INTERFACES.md).
The [edition guide](docs/EDITION.md) follows the common TypeScript, Go and Rust
documentation sections.

## Run the comparable demo

Supply a **local test MariaDB account permitted to create/drop disposable
databases** through `DB3_DEMO_ADMIN_URL`, then:

```sh
python3 apps/demo/run.py --port 3002
```

Open `http://127.0.0.1:3002` and choose **Enter demo workspace**. The launcher owns
one uniquely named database/data directory and removes them on shutdown. The
account is `demo@example.test` / `demo-workspace-password`. See
[demo instructions](apps/demo/README.md) for retained data and build options.

This exercises sign-in, field-backed notes, queued summaries, AI tools, private
uploads, inbox/mail previews, flows and live updates. The default AI is clearly
labelled **Demo provider** and makes no paid calls. One Vue source tree renders
on the server and hydrates in the browser. Included bundles run in bounded
isolated QuickJS contexts; no Node SSR server is needed. Frontend rebuilding can
use an existing matching Vue/esbuild installation.

## Starter and distributed workers

```sh
cargo run -p db3-starter-rust -- commands
# Set DATABASE_URL to an explicit development database for maintenance/runtime.
cargo run -p db3-starter-rust -- apps:init
cargo run -p db3-starter-rust -- apps:install hello
cargo run -p db3-starter-rust -- apps:install hello/reports
cargo run -p db3-starter-rust -- hello:greet Steve
cargo run -p db3-starter-rust -- serve-all 16
```

`serve-all` shares web, scheduling and sixteen async job slots in one application.
`serve` runs web, `work 16` runs workers/scheduling, and `queue:work 16` runs only
workers. Compatible binaries can run on other machines with shared queue,
database and required storage. Workers refill slots continuously; blocking work
uses a separate bounded lane. No process is created per job. At-least-once
effects still require application/provider idempotency.

Feature apps use the same recursive definition for controllers, commands, jobs,
schedules, models/migrations, client metadata and children. Native inclusion uses
Cargo; install/upgrade/uninstall uses explicit durable maintenance. Uninstall
retains data/history and refuses dependants or unfinished work. Maintenance needs
runtime processes stopped and drained. See
[installation](packages/app/src/apps/installation/README.md),
[workers](packages/app/src/queue/README.md) and
[scheduling](packages/app/src/scheduler/README.md).

## Verify

```sh
# Tests fail if the local disposable-database configuration is absent.
cargo test --workspace --offline
# Include a dedicated local Redis/Valkey server for optional cache integration.
cargo test --workspace --all-features --offline
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo fmt --all -- --check
node --test packages/app/src/websocket/tests/client.test.mjs
```

Set `DB3_TEST_DATABASE_URL` for real local MariaDB tests. The all-features gate
also needs `DB3_TEST_REDIS_URL` for a dedicated local Redis/Valkey server. Tests
use actual services/disposable schemas; only external providers are simulated.
The [verification report](docs/SERVICE-VERIFICATION.md) records the complete gates
and Chrome demo checks. Historical reports remain in `docs/` for earlier field,
runtime and composition increments.
