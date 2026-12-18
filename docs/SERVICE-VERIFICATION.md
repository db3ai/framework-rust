# Framework service verification — 10 November 2026

This increment continues the independent Rust implementation against the actual
TypeScript `packages/app` source, contracts and tests. Three implementation agents
owned AI/network, auth/communications, and storage/media/serialization/flows;
shared services, HTTP/SSR adapters, composition and the demo were integrated in
the parent task. Each remaining service was reviewed before implementation and
has a service-local contract/README and `tests/` folder.

The result is a broad functional port and runnable application. It is not a
claim of complete TypeScript feature parity. [PORTING.md](../PORTING.md) records
remaining leaves and [INTERFACES.md](INTERFACES.md) summarizes public boundaries.

## Complete verification gates

| Gate | Result |
| --- | --- |
| `cargo test --offline --workspace --all-features` | **290 passed, 0 failed, 0 ignored** |
| `cargo clippy --offline --workspace --all-targets --all-features -- -D warnings` | Passed |
| `cargo fmt --all -- --check` | Passed; Rust uses tabs |
| `node --test packages/app/src/websocket/tests/client.test.mjs` | **3 passed, 0 failed/skipped** |
| Final focused demo targets, including stale-worker lease regression | **2 passed**, disposable schemas removed |
| `cargo build --offline -p db3-demo` | Passed |
| Real Chrome application test | Passed; no runtime, hydration or HTTP error responses |
| Function documentation / test-location checks | No Rust functions missing doc comments; no test bodies outside owning `tests/` folders |

The 290-test total breaks down as follows. The final focused demo rerun repeats the same
two cases and is not counted again.

| Coverage | Passing cases |
| --- | ---: |
| Application service unit tests | 184 |
| Application service MariaDB integration tests | 93 |
| Real Redis/Valkey cache integration | 2 |
| Composed demo and stale-worker regression with real MariaDB | 2 |
| Axum HTTP/streaming/WebSocket adapter | 5 |
| Embedded Vue isolation/limits | 2 |
| Reusable nested Hello app | 1 |
| Pure helper | 1 |
| Total Rust cases | **290** |

Test configuration uses an explicitly local MariaDB account permitted to create
and drop uniquely named `db3_rust_test_*` databases. The harness compares database
inventories before/after the full run and each SQL gate; **no new test schemas
remain**. Credentials were not printed or stored in source.

The optional `redis-integration` target requires `DB3_TEST_REDIS_URL`. Verification
built the pinned official Valkey 8.1.3 source into a temporary directory and owned
one isolated loopback server with persistence disabled. Tests proved stored null,
expiry, local factory coalescing and exact namespace clearing, preserving both
nested namespaces and manually authored sibling keys. The server was stopped
and its test data removed afterward; no system Valkey service was installed.

External AI, authentication, S3 and mail endpoints use owned localhost protocol
fixtures or deterministic external-provider implementations. Database, crypto,
storage, workers and service state are real. Tests make no paid provider calls,
contact no live auth provider/bucket and send no external email.

## Behavioral coverage

- **AI:** Responses/chat-compatible HTTP requests, bounded robust SSE, structured
  output, embeddings/images, retries/fallback classification, no replay after
  emitted output, tools, usage/cost/budget uncertainty, actor-owned request lineage,
  durable conversations and writer fencing/stop, FIFO queued followups, durable
  tool recovery, settlement-only retry, attention receipts and shared SQL RPM/TPM/RPD
  reservations. AI has 11 real SQL cases in addition to provider/agent unit tests.
- **Authentication and realtime:** Actual RSA/JWKS verification, account/provider
  ownership, password reset/suspension, digest-only revocable tokens, independent
  actors, nested HTTP/command setup and deferred-stream masking. WebSocket tests
  use real local sockets, durable auth, changed resource policies, origin refusal,
  bounded messaging, channel cleanup and presence.
- **Records and schema:** Nineteen concrete field implementations remain separate.
  Tests include secrets, compound field lifecycle, projections/fill, actual
  transactions/savepoints/closed scopes/row locks, soft delete/restore preserving
  pending fields, typed bulk patches and batched shared relations. Generated typed
  schema SQL executes against MariaDB, including foreign keys, JSON validation,
  conservative widening and quote-bearing literals. Live introspection/automatic
  snapshot-ledger execution remains unimplemented.
- **App maintenance:** Immutable install/reinstall, retained-data uninstall,
  dependency safety, pending-work refusal, runtime admission/drain, unclean markers,
  partial/cancelled DDL repair and authored rollback with pending-reverse recovery.
- **Queue and scheduler:** Thirteen queue cases cover refill without a batch
  barrier, competing independent pools, expiration/fencing, lease renewal during
  I/O, retry/deferral/panic, timeout/native-work cleanup and drain. Seven scheduler
  cases cover replicas, bounded fair catch-up and interrupted queue acknowledgment.
  This verifies shared backend coordination locally; no multi-computer deployment
  or full application throughput benchmark was performed.
- **Storage/media/serialization/flows:** Capability-rooted real local files,
  signed S3 multipart fixtures/abort, scoped media/duplicate names, durable cancelled
  upload repair, actual native image codecs, bounded variants, registered versioned
  envelopes/current model references, nested flow snapshots/replay and real queued
  block execution with lease fencing.
- **Communications/shared services:** Recipient validation and partial channel
  outcomes, inbox dedupe/ownership/state/commit signals, actual mail preview files,
  cache invalidation/factory cancellation, ordered async events, concurrent bounded
  health checks, typed configuration/validation, redacted logging destinations and
  bounded best-effort devtools delivery.
- **Shutdown:** Cancelled first observers and overlapping callers cannot strand
  cleanup. Callback factory/future panics are contained, all registered cleanups
  run, and provided cache/log/WebSocket/devtools resources drain before the normal
  database cleanup. Default/provided cache resolution has one identity.

## Comparable demo and Chrome evidence

[`apps/demo`](../apps/demo/README.md) uses the actual installed recursive app
contract with `/demo/controller/action` routes, field-backed notes, migrations,
app-owned jobs and interval scheduling. Web, eight continuously refilled async
worker slots and scheduler share the host. No process is spawned per job.

The application uses durable auth/AI/inbox/media/flow state, allowlisted record
serialization, validation, event-driven notifications, real local mail previews
and authenticated browser channels. Its integration test also creates a second
account and verifies that notes, files, inbox and pending job counts cannot cross
that boundary. It waits for durable job completion before checking mail effects.
A separate regression proves an expired/replaced attempt cannot regress a ready
note or overwrite its summary. Both state transitions lock the actual queue row
then note row, check fresh database time after lock acquisition and commit before
provider I/O. Expiry while waiting for a lock is rejected; no SQL connection is
held during the model request.

AI is explicitly labelled **Demo provider** by default. The application exercises
the real framework agent/tool/queue/persistence path while the external model is
deterministic. Explicit live-provider configuration enables real calls; local
verification did not use it. Notifications are best-effort after commit and do
not imply a transactional outbox or guaranteed external delivery.

One Vue source tree builds server and client bundles. The optional `db3-ssr-vue`
adapter runs the prebuilt server renderer in fresh bounded QuickJS runtimes;
there are no filesystem/network/backend bindings and no Node SSR process.
Rust tests inspect rendered first-response content. Chrome checks hydration,
sign-in, note creation, queued summary completion, live updates, AI workspace tool,
file upload, inbox, flow execution, authenticated reload and responsive layout.
At 390px width, one app root/navigation remains and the document has no horizontal
overflow. Console/runtime/hydration errors and HTTP error responses fail the test.

The final browser run passed all checks. Its dedicated headless context/browser
closed in `finally`, and the test asserted disconnection before exiting. No user
working tabs were navigated or resized; unrelated existing browser profiles were
left untouched. The only intentionally retained runtime is the local demo server
for review at **http://127.0.0.1:3002**. Its launcher removes its owned schema and
data on graceful shutdown. The earlier demo instances were stopped and cleaned.

Screenshots from the final run:

- [Desktop](artifacts/db3-rust-demo-desktop.png)
- [Mobile](artifacts/db3-rust-demo-mobile.png)

Reproduce with an existing Playwright installation:

```sh
DB3_BROWSER_MODULES=/path/to/node_modules \
DB3_DEMO_URL=http://127.0.0.1:3002 node apps/demo/tests/browser.mjs
```

Prebuilt Vue assets and their MIT license are included. Rebuilding uses an
existing matching Vue/esbuild installation via the documented `build.mjs`; npm
was not invoked and the TypeScript reference was not edited.

## Publication and limits

The local Notes compaction fixture verifies a tool round, a pending follow-up,
worker replacement and provider credential rotation in the default and API
builds. A Responses stream test covers encrypted context at the terminal event.
[Shared compaction contract](../contracts/README.md#compact-a-long-ai-conversation)

Remaining AI context measurements and browser/policy work, live schema automation, Valkey
queue/push wakeups, calendar schedules, native media codec gaps, arbitrary scripting
and package/client/release tooling are explicit in the porting map. MariaDB is
still the durable queue backend; Valkey storage currently belongs to cache.
The demo is functional evidence, not a matched production performance or
hosting-capacity result.
