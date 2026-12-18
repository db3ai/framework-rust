# Reviewed TypeScript contract

Reference: Events.ts and Events.test.ts. Exact concrete type identity; snapshot listeners; await in registration order; first failure stops dispatch; once removed before invocation even overlapping dispatch; unsubscribe/forget/clear idempotent; host close clears registrations. Events remain process-local and never imply durable delivery. Rust owns event data through Arc for asynchronous callbacks.
