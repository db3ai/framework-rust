# Durable app, queue and scheduler increment — 2026-11-09

Separate implementers owned installation/lifecycle, queue/workers and scheduling
against agreed contracts, followed by cross-review and integration into the same
host and starter. The TypeScript framework was not edited or built.

## Workspace gate

- `cargo test --offline --locked --workspace`: **95 tests passed**, zero failures
  and zero ignored tests, with the real local database fixture configured.
- `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`: passed.
- `cargo fmt --all -- --check`: passed.
- The MariaDB tests created uniquely named disposable databases and removed them.
  An outer schema inventory verified that no new Rust test schemas remained.
  No production database was used.
- The HTTP adapter's WebSocket test used a real localhost listener and passed.
  No browser, browser tab or browser automation daemon was started.

The 95 tests comprise 57 framework unit tests, one ActiveRecord integration test,
11 installation tests, 13 queue tests, two runtime-composition tests, seven
scheduler integration tests, one reusable-app test, two HTTP adapter tests and
one Pure test. The runtime fixture requires `DB3_TEST_DATABASE_URL`; missing
infrastructure is an error. The older ActiveRecord test still returns early when
its fixture is absent, so the configured database run matters.

Independent disposable database fixtures are bounded to four per test binary.
Each fixture can own its own pool and runtime-lock connections. This controls
test-infrastructure contention; each test's competing workers, concurrent handlers,
replicas and request operations still run concurrently. Production worker
concurrency is independently configurable. Lease tests cross their original lease
deadline and verify both live renewal and stale-token refusal.

## Behavior evidence

Installation covers parent/dependency ordering, retained-data uninstall/reinstall,
immutable checksums, downgrade and drift refusal, pending-before-DDL persistence,
partial/cancelled SQL, inspected repair, competing installation locks, runtime
admission/draining, unclean-marker recovery and failed-close retry. Safety metadata
probes accept only actual missing-table errors as absence. A real broken-view
regression checks fail-closed metadata handling; global user/grant changes were
not made to simulate a restricted administrator.

Queue coverage includes independent pools competing for claims, terminal dedupe,
retry/defer/fail/panic outcomes, incompatible versions, renewed leases and fencing,
two overlapping handlers with immediate slot refill before a slow peer finishes,
graceful/cooperative/forced shutdown, an already-executing database claim, and
separately bounded native work that outlives cancellation or a handler timeout.

Scheduler coverage includes competing replicas, bounded/fair catch-up, monotonic
coverage, immutable binding fingerprints, cancellation and a real database failure
after queue acceptance but before occurrence acknowledgement. Recovery reuses the
same accepted job ID. Composition tests execute app-owned schedule payloads through
app-owned handlers on the shared host and drain HTTP/CLI operations before removal.

Review and database runs found and fixed binary-collation decoding, maintenance
locks released only after asynchronous socket cleanup, native work escaping lease
supervision, cancellation of in-flight claims, and MariaDB deadlock 1213 during
concurrent claim/completion. The queue retries only confirmed rolled-back atomic
statements, with the same arguments and token. Unknown outcomes remain subject to
lease recovery. Temporary diagnostic logging was removed.

## Real starter processes

A separate smoke run built the actual starter executable and initialized a fresh
local database. It installed Hello and Reports, executed a namespaced app command,
and launched two independently owned `queue:work 2` processes sharing that database.
Both processes claimed work. Together they completed 24 explicitly dispatched
jobs and one job accepted by `scheduler:tick`.

The run checked refusal of uninstall while runtimes were active, sent SIGINT to
both workers, required successful exits and an empty runtime-registration table,
then checked child/dependency ordering during uninstall. An inserted model row and
the migration ledger survived uninstall and reinstall. A fixture-only 20 ms claim
delay kept work available for both polling processes; this was functional evidence,
not a latency/throughput benchmark.

Both owned worker processes were stopped and reaped, log handles closed, and the
disposable database dropped and checked absent in a `finally` cleanup path.

## Limits and delivery

This implements the current installation/queue/scheduler stage, not full framework
parity. Maintenance requires all runtimes to stop. Uninstall retains data/history;
there is no rollback executor, native package hot-loading or online fleet upgrade.
Migration risk labels and SQL are trusted author-reviewed inputs; model checks
cover table/column presence, not complete schema diffing. Per-app lifecycle hooks
remain separate work.

Queue execution is at least once. External side effects require domain/provider
idempotency. Native closures cannot be forcibly killed; shutdown continues lease
supervision while known native work finishes when the database remains available.
Database waits and native work are not bounded by an async handler drain deadline.
The backend is MariaDB; retention/replay tooling and other backends remain work.
Scheduling currently supports UTC intervals, not cron/calendar/DST rules.

No multi-machine deployment, throughput benchmark, memory-sizing claim or real Vue
SSR/hydration verification is implied by this gate. Changes remain local and
uncommitted, with no publication or deployment. Validation uses an isolated task
copy; handoff checks original-file hashes and verifies the copied source bytes
while preserving the existing checkout and unrelated edits.
