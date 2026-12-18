# Reviewed development event delivery contract

TypeScript reference: HttpEventDispatcher.ts, DevtoolsEventDispatcher contracts,
environment helper and HttpEventDispatcher.test.ts. Instrumentation is explicitly
best-effort: bounded oldest-drop pending queue, ordered batches, delayed partial
flush, request deadline, discard failed batches and pause later sends. Dispatch
must never hold up product work. Flush sends the next batch; close stops admission,
bypasses backoff, drains accepted data and discards the rest after a failed batch.
The service receives already-safe structured events and performs no global logging
or automatic provider activation. Environment URL resolution is explicit.

The Rust lifecycle strengthens the reference's caller-owned shutdown: all close
callers share one owned completion. Dropping the first wait future cannot cancel
the drain, and concurrent callers wait for the same operation. Shutdown closes
admission synchronously when first polled, stops the timer, waits for the active
ordered delivery and bypasses backoff for remaining accepted batches. One total
`close_timeout` bounds this work. At expiry, remaining events are discarded and
both worker-owned and caller-owned active HTTP sends receive cancellation.
Dropping the final public dispatcher also cancels its own timer/request worker.

Service-local tests use owned localhost listeners and controlled response gates
to verify first-waiter cancellation, concurrent close waits, ordered draining and
cancellation of an active manual flush whose request timeout exceeds the shutdown
budget. Fixture listeners/tasks are released by their own `Drop` implementation.
