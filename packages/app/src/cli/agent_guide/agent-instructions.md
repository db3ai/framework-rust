# db3 Framework for Rust

Use the framework version and features declared in the application's
`Cargo.toml` and `Cargo.lock`. In a packaged starter, local framework crates
live under `framework-preview/crates/`. Read their public interfaces and
service guides. Keep application policy in its owning module and use tabs
and Rust documentation comments.

## Handle Requests

Register routes with the framework router and adapt them through the app's
HTTP adapter. Keep request context per request. Use the network service
for bounded outbound requests and propagate cancellation through streaming
and storage operations.

## Handle Data

Use field-owned mappings and projections for model data. Register owned
models and apply committed migrations through the app's migration role.
Authorize private cache keys and file access with the current owner or tenant.
Invalidate derived data after the write commits.

## Realtime

Authorize the socket session and each subscription with the app's access rules.
Publish committed events through the registered realtime service. Give a worker
its configured relay when it publishes to web processes.

## Workflows

Register versioned jobs and handlers on the owning `AppDefinition`. Use
`queue:make-job` to start a job, then implement its handler before submitting it.
Keep external effects idempotent and let workers own retries and drain.

## Cloud

Read `db3.app.json` for migration, web and worker commands. Verify the built
app's readiness and run its usual migrations against a disposable MariaDB.
Use the selected environment's settings for database, storage and service
credentials.

## AI

Bind named agents and tools through the app's provider and authorization
settings. Give coding tools only the workspace paths the user authorized.
For defensive review, point to the affected control and source and verify
the fix with an application test. Use synthetic provider responses in tests.

## Authentication and Security

Resolve the session and authorize the resource through the current app.
Keep credentials in the app's secret configuration. Include ordinary failure
paths and checks across two users or tenants when changing access rules.
