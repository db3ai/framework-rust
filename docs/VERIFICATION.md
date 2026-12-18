# App contract increment — 2026-11-09

This records the earlier composition/planning increment. The subsequent durable
installation, queue and scheduler work has its own [verification record](RUNTIME-VERIFICATION.md).

The implementation continued the existing independent Rust port. The TypeScript
framework was read as the behavioral source and was not modified. Separate
implementers worked from agreed app, migration and SSR contracts, followed by
cross-review and integration in the shared host and starter.

## Verified

- `cargo test --offline --locked --workspace`: **59 tests passed** across the
  framework, HTTP adapter, Pure and reusable Hello app.
- The existing MariaDB ActiveRecord test ran with `DB3_TEST_DATABASE_URL` set to
  the established local test account. Its uniquely named database was created,
  exercised and dropped. Schema inspection confirmed no new Rust test schema
  remained afterwards. No production database was used.
- The WebSocket test used a real localhost listener and passed. The initial
  sandboxed attempt could not bind a socket; the complete gate passed after
  running with localhost access.
- `cargo clippy --offline --workspace --all-targets -- -D warnings` passed.
- `cargo fmt --all -- --check` passed.
- Starter command discovery, parent/child greeting commands and invalid argument
  rejection were checked through the runnable binary. The feature crate also
  exercises HTTP and command dispatch through public framework exports.

Behavior coverage includes recursive namespaces, dependency API generations and
cycles, explicit parent selection, portable table ownership, atomic route
registration, mandatory host guards, app-scoped service identity, command
validation and request isolation. Migration tests include immutable checksums,
history order and owner isolation, risk policies, retained rollback history and
refusal of an impossible rollback without authored down bytes. SSR tests cover
build identity, JSON/script escaping, literal marker handling, private errors,
cache headers and concurrent request data isolation.

Review found and fixed synchronous callback factories running before their fresh
request scope and a migration planner accepting rolled-back history without an
authored reversal. No browser automation, browser tabs or long-lived test servers
were created. The test suite's localhost listener is closed with its test task.

## Limits

This is not full framework parity. The migration component only plans reviewed
assets and performs no SQL. App selection is an immutable in-process snapshot,
not durable installation or online disable/draining. Jobs and schedules are
validated metadata, not dispatch or execution. The SSR component is a buffered
renderer/document boundary; no real Vue renderer, frontend build or browser
hydration was tested. No performance claim follows from this test run.

No commit, package publication or deployment was performed. The original Rust
checkout's uncommitted state was preserved. Source changes were verified in an
isolated writable task copy before being copied back with original-file hash
checks and a content check of the resulting source tree.
