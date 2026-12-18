# Flows

## Named graphs (version 2)

`graph::GraphCompiler` compiles the portable version 2 JSON format into named
steps with checked edges, exits, ancestors and references. Register application
metadata and callbacks before compiling. `CompiledGraph::run_inline` lets an
app preview the graph with validated inputs and a caller-scoped settings map.
Outputs preserve reference types, skipped branches produce null, and a
registered error edge can route a safe app-defined failure.

`graph::DurableGraph` installs a v2 store alongside the existing v1 tables.
Register its exact job with the installed app, call `DurableGraph::start`
to snapshot a graph, and register its leased handler
with the app worker. Step transitions and downstream jobs commit together.
If the worker loses its acknowledgement, a later delivery skips the
committed step. Call `recover_exhausted` at a worker idle or maintenance
boundary to route final attempts whose worker exited before acknowledgement.
The application authorizes run access and owns effect idempotency.
Use `replay` to retain lineage while running the original definition or a
newer definition of the same flow. The app can retain or replace the input.

Configure `with_flow_resolver` before registering the durable handler. The
resolver returns a child definition by name and may be called on a retry.
Use `check_definition` before saving an edited definition to report missing
child definitions, missing or unknown inputs and attempts to await itself.
`flow.run` publishes the awaiting step and child jobs in the same transaction.
The child's terminal result resumes the waiting step or routes its error
edge. `flow.start` publishes a detached run and returns its ID without waiting
for the result. Both calls validate resolved settings against the child's
inputs and snapshot the accepted child definition. Awaited calls admit up to
eight runs in one chain, including the root. Keep credentials in the block
that uses them because run inputs are persisted.

For `trigger.webhook`, mount `flow_webhook_routes` on the application's
existing HTTP router. Each definition names a bearer token setting. The
resolver accepts either a flow name or its ULID. A delivery's idempotency
receipt commits with the run and its first queue jobs. An equivalent retry
returns the accepted run ID and a changed payload with the same key returns
HTTP 409. Supply settings through `with_environment` and use the app's leased
worker and recovery boundary.

For `trigger.form`, mount `flow_form_routes` with a `GraphFormHost`. It renders
declared input fields, returns entered values with validation errors, and
starts a run through the existing queue. Use `embedOn` for origin restrictions
and configure both Turnstile settings to verify challenges server-side.

For `trigger.schedule`, declare a version-one start job distinct from the
step job. Add it with `DurableGraph::with_scheduled_flows` after supplying
a resolver by stable flow ID. Register the service's handlers and call
`keep_schedules()` before the worker runs. The durable queue owns the delay.
The start handler links each occurrence to its run under the queue lease,
so recovering a delivery preserves the accepted run.
[Calendar and delayed delivery contract](../../../../contracts/README.md#notes-scheduled-workflow)

## Durable sequential flows (version 1)

`FlowDefinitionStore` owns source graphs. `FileDefinitionStore` stores deterministic
`<flow-ulid>/flow.json` files, stable paths and content revisions, rejecting stale
editor writes. Source definitions stay separate from durable `FlowRun`, block
steps and ordered events. File revision checks serialize writes through one
store instance; unrelated external writers still require a host editing policy.

`BlockRegistry` contains explicit versioned executable callbacks. Definitions
contain only contracts/configuration/layout, never serialized Rust code. The
compiler validates stable identities, named ports/types, required connections,
configuration and one connected sequential execution path. It rejects branches,
merges, cycles, disconnected blocks and undeclared fields. Value validation
applies detached defaults and normalizes absent optional values to null.

Framework `flow.input`, `flow.output` and `flow.subflow` contracts are resolved
before persistence. Nested source graphs are snapshotted recursively with cycle
and depth rejection. Runs retain immutable parent/child snapshots, step inputs,
outputs, attempts, errors, durable block logs and replay lineage. Original versus
latest-source replay is explicit, including child source edits. App-owned trigger
occurrences can be validated through `trigger()`; external delivery remains an
app integration responsibility.

`run_inline()` is an explicit durable local execution mode. A queue binding uses
the existing application `Queue` and registered exact job/version, one queued
boundary per top-level block. Call `register_handler()` during worker bootstrap.
`reconcile()` recovers pending-step/queue-acceptance acknowledgement gaps using
stable idempotency keys. Flow commits verify the actual queue lease and fencing
token; stale attempts cannot advance runs. Nested snapshots dispatch independent child block jobs. A waiting parent defers
its delivery without consuming retries or holding a worker slot, then resumes
from the durable child result. Child and parent commits retain their own actual
queue lease fences.

Block callbacks execute outside SQL transactions. Callbacks own their effect
idempotency because delivery and retries are at least once. A started blocking
callback should use the application's bounded worker lane. Inline execution does
not claim distributed recovery of an interrupted running callback; production
background work uses the queue binding.

Tests live in `flows/tests/`: actual compiler/validator contracts plus real
MariaDB runs, retry/failure/logging, nested snapshots/replay and the framework's
actual queue worker. No generic arbitrary-SQL block bypasses app-owned models.
