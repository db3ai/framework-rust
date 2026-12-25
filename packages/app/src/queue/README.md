# Durable jobs and async workers

The default queue persists accepted work in MariaDB. A worker resolves the stored
name/version using the same compiled application definitions used by web routes.
One worker process polls many asynchronous handlers concurrently up to a configured
limit. It does not create a process or retain a database connection per running
job. The same application can run additional workers on other machines against
the shared backend and compatible resources.

## Run a MariaDB worker from the console

Register `create_queue_worker_command` with the application's named pools.
Create a `Worker` with the installed job handlers, then apply each selected
`WorkerPool` with `with_pool`. The worker applies exact names and wildcard
exclusions in the atomic MariaDB claim. Use `run_once_with_stop` for a single
available delivery and `run` for a continuous pool. Use
`with_attempt_observer` to observe the current lease's confirmed outcome.
Wait for the pools to drain before closing their admitted runtime.

`WorkerPool::interval` sets the idle interval. Set `stagger` to spread
initial slot admission over it and pass the resolved console name to
`Worker::with_name` for durable worker observations. The Redis worker
accepts the same startup interval through `RedisWorker::with_startup_spread`.

Workers observe the signals owned by `RuntimeSession::queue_wakeups`. To
connect processes, mount `QueueWakeups::mount_relay` on the private server
router and configure the producers and workers with the same relay URL and
service token. A worker host runs `follow_remote` once for all its pools
and cancels it on shutdown. Cancel the server's relay stream shutdown signal
before draining HTTP responses.

Set `Worker::with_push_wakeups` when every producer signals accepted work.
The idle worker uses a single deadline for the next available delivery or
expired lease among admitted queues. Legacy clients keep the interval as a
fallback. A notification carries no payload and only triggers a database
claim check.

[Notes worker console](../../../../docs/EDITION.md#run-a-mariadb-worker-from-the-console) · [Shared MariaDB worker contract](../../../../contracts/README.md#run-a-mariadb-worker-from-the-console)

## Run a Redis-backed queue

Rust v0.1.0 and Go v0.1.0 can share ordinary jobs with the updated TypeScript
source. Published TypeScript App 0.1.1 cannot consume native jobs. Deploy
compatible workers on a new prefix and drain the previous pool separately.
Use the same Redis database and explicit prefix in each edition. Register
the same job names and JSON schemas on all workers for that queue. Send
language-specific jobs to dedicated queues. Use an idempotency key for side
effects because work may be reclaimed when a lease expires.

See [the tested revisions and migration checks](../../../../docs/AGENT-WORKER-PARITY.md#can-the-workers-share-redis).

Use `create_queue_worker_command` with the application's named pools and worker
callback to register `queue:work` and its alias. The callback receives validated
admission and the console's cancellation signal. For Redis, `RedisWorker::run_once`
checks one eligible delivery and returns its fenced attempt outcome or `None`.
It reuses the long-running worker's registration, lease and settlement path.
[Notes worker console](../../../../contracts/README.md#run-a-queue-worker-from-the-console)

Enable `db3-app`'s `redis-queue` feature and connect a `RedisQueueDriver`
from `db3_app::queue::redis_backend`. Use a `redis://` connection on the
private network and an application prefix shared by producers and workers.
Create an `Envelope` with the registered handler name, data and attempt
limit. `push()` returns the durable ID. `claim()` returns the reservation
used by `renew()`, `release()`, `defer()`, `complete()` and `fail()`.
First claims read the stored attempt count while keeping application data
opaque to Redis.

Use `RedisWorker::new` with a `WorkerOptions` queue selection and concurrency
for a worker pool. Register handlers by name and pass the host's `Cancellation`
to `run`. The pool blocks for a notification or the next stored deadline.
Handlers return `Outcome::Success(Some(Completion { value, ttl }))` to retain
a JSON result of up to 256 KiB with the successful reservation. Use `inspect`
to distinguish pending work from a retained result, and use the envelope to
authorize receipt access. Register `on_result_committed` before `run` to send a
bounded notification after the current lease stores a receipt. The observer
owns delivery errors. The SQL queue supports transactional dispatch and
the installed-app scheduler. The Redis feature shares its client with the
optional cache. Drain handlers before closing the driver.

When saved application data exceeds the JSON value range, the driver keeps
the raw data with its delivery. An ordinary handler settles the delivery as
failed without running application code. Register with `register_raw_data`
to validate that input explicitly. Read it through `Envelope::raw_data`.
The ordinary value view supplies a null data placeholder in this case.
Failure inspection and replay retain the original data.

Drain workers on older driver revisions and upgrade queue operators before
sharing an existing prefix with other editions. The upgraded drivers read
existing pending jobs and expired reservations. Use application idempotency
keys for external side effects.

### Replay a retained Redis failure

On an authorized queue prefix, use `driver.failed_job(id).await` to inspect
the original. `driver.retry_failed(id, redis_backend::RetryOptions::default())`
stores a replacement using the existing producer and wakes eligible workers.
The new delivery starts with a fresh ID and UUID. Its `retryOf` references
the immediately preceding terminal record.

Set `queue`, `max_tries` or `delay` to override delivery. `backoff` and `origin`
use values from the portable envelope. A positive `retry_for` starts a fresh
ordinary retry window. Its default clears the old deadline. The CLI producer
commands also accept an application-provided `RedisQueueDriver`.

[Shared Redis replay contract](../../../../contracts/README.md#replay-a-redis-queue-failure)

## Installation and application composition

Run `Queue::initialize(&database)` explicitly during infrastructure maintenance,
before admitting runtimes. It acquires the common maintenance lock and refuses
live or unclean runtime markers. It creates `db3_queue_jobs` and the separate
`db3_queue_workers` observation table; it does not
install application models. `AppManager::start_runtime()` validates installed
apps and returns the `Arc<RuntimeSession>` passed to `Queue::new`.

Each job is declared by an app with a positive payload version. Dispatch and
worker construction validate the owner, fully qualified job name and version
against that installed snapshot. The handler registry must contain exactly the
runtime's declared jobs. An incompatible stored payload is failed explicitly;
it is never handed to a handler for another version. Current upgrades require
maintenance and an empty nonterminal queue for the affected owner.

```rust
use db3_app::apps::AppPath;
use db3_app::queue::DispatchRequest;
use serde_json::json;

let mut request = DispatchRequest::new(
	AppPath::new("crm")?,
	"crm.refresh",
	1,
	json!({"customer_id": "customer-17"}),
);
request.idempotency_key = Some("refresh:customer-17:revision-2".into());
let accepted_id = queue.dispatch(request).await?;
// Acceptance means durable storage, not completion of the operation.
```

`Queue::inspect()` returns durable status for an owner present in this runtime.
Terminal records and their idempotency identities remain after success/failure.
The same owner/key returns the original ID only when the name/version, payload,
queue and retry/delay policy match. Different requests using that key are refused.
Another owner has a separate key namespace. There is currently no automatic
terminal-record purge; deleting these rows would change deduplication guarantees.

`dispatch_in_transaction` and `dispatch_in_scope` compose queue acceptance with
caller-owned SQLx transactions or native ActiveRecord/savepoint scopes. They use
the caller's exact connection, validate the selected database and preserve the
same deduplication contract. The caller retains its runtime operation through
commit or rollback. Call `queue.notify_committed().await` after the
successful outer commit to signal push-only workers. A failed domain
transaction rolls back its queue insertion and leaves it invisible.

Payloads are JSON data, not serialized Rust code. They are bounded to one MiB.
Names and keys are bounded ASCII; state and payload/error text use explicit
Unicode-capable storage. Private operational diagnostics must only be exposed
through an authorized administration boundary.

### Dispatch a job from the console

Register the definitions returned by `create_queue_commands(default_queue)` on
the application's `CommandRegistry`. Provide an admitted `Arc<Queue>` on the
host as part of CLI preparation. The registry supplies help and validates the
arguments. The queue uses the installed handler's owner and payload version.

Use `queue:dispatch JOB [JSON_OBJECT]`. `--queue` overrides the configured
destination, `--delay` sets the time to the first claim in seconds, and `--tries`
sets the maximum attempts. The console returns the new delivery ID for an
ordinary worker to process. A command host can admit the installed catalogue
without opening an HTTP listener or constructing an external provider.

### Configure job retries

Set `DispatchRequest::backoff` and `retry_for` on ordinary or transactional
dispatch. `RetryBackoff::from_env` resolves the four `QUEUE_RETRY_*` settings
documented in the shared guide. Configuring one of them selects adaptive
backoff at acceptance. A job with a retry window uses the configured default
if its producer omits the policy. Deliveries without an adaptive policy use
their fixed retry delay.

Use `ClaimedJob::next_retry_delay` when application bookkeeping needs the
retry decision. Pass the existing transaction when it owns the domain writes.
The worker shares that attempt's sampled delay and due time. `JobOutcome::Defer`
uses an explicit delay and keeps the attempt budget. `JobOutcome::Fail` ends
the delivery. Apply `Queue::expand_retry_policy_schema` during release.

[Shared retry contract](../../../../contracts/README.md#configure-job-retries)

### Replay a failed queue job

Run `queue:failed --limit=25` for operator metadata. Authorized code can
read full records with `Queue::failed_jobs` and restrict one lookup to its
application owner with `Queue::failed_job`.

Use `queue:retry FAILED_JOB_ID` for trusted console access. The replay
preserves the source app, job identity and payload version. Omit `--queue` or
`--tries` to inherit the original settings. Use `--delay` to defer the new job.

`Queue::retry_failed(&owner, &failed_id, RetryOptions::default())` creates a new
MariaDB delivery from a terminal failure. It retains the original receipt,
handler version, queue, retry budget and accepted backoff. Supply overrides to
route or delay the replacement or set a fresh `RetryOptions::retry_for` window.
The replacement starts at attempt one
when claimed. `JobRecord::retry_of` records the source failure. Each replay
creates a separate job. Authorize the owner and review the failed job's
effects before replaying. Owners with removed handlers or incompatible
payload versions must restore a compatible registration first.

Use `Queue::initialize` to provision the MariaDB schema, or
`Queue::expand_retry_schema` to add replay lineage during a compatible
release. Existing deliveries retain their IDs and state.

## Record a job run

Apply the queue schema and `initialize_job_run_history`. Use
`Queue::create_job_run` with a `NewJobRun` for an installed job, then
`enqueue_job_run` with its `DispatchRequest`. Inside the registered handler,
`current_job_run` provides its active execution. Use `run`, `checkpoint`
and `log` to read saved state, merge progress and append diagnostics. Return
the result of `block(reason)` to retain a stopped run for operator recovery.

Add `JobDefinition::recorded` to prepare authorized ownership and saved
input from an ordinary named dispatch. The admitted queue uses this
factory automatically. Dispatch in a caller's SQL transaction saves the
run and delivery together. `RedisQueueDriver::push_named` applies the same
factory when the producer uses Redis.

Authorize the tenant and subject before launch or history lookup. Call
`request_job_run_cancellation` from trusted administration. Check
`assert_active` between external effects and make each effect idempotent.
Use `find_job_run`, `job_run_attempts` and `job_run_events` to inspect history.

With the `redis-queue` feature, use `RedisQueueDriver::push_recorded` to
publish a saved run and `RedisWorker::register_recorded` with the same run
store. The handler reads `current_job_run` and saves progress through the
same APIs. Return `block_broker(reason)` to retain a blocked run. The Redis
worker acknowledges a terminal run after committing its history in MariaDB.

[Shared lifecycle contract](../../../../contracts/README.md#record-a-job-run)

## Chain queue jobs

Pass the first `DispatchRequest` and its ordered `ChainStep` values to
`Queue::chain`. For an application transaction, supply the steps in
`DispatchRequest::chained`. The worker commits completion and the next
delivery together. A terminal failure keeps the tail for `retry_failed`.
Apply `Queue::expand_chain_schema` and upgrade workers before submitting chains.
For Redis, a successful reservation settles the parent and admits its successor
in one operation. A redelivery of the accepted recorded job can finish that
operation after its MariaDB run has completed.
[Shared chain contract](../../../../contracts/README.md#chain-queue-jobs)

## Batch queue jobs

Pass independent requests to `Queue::batch` or use
`RedisQueueDriver::push_batch` with Redis envelopes. Each request keeps its
own delivery options. `BatchDispatchError::accepted` carries the receipts
acknowledged before a failed submission.
[Shared batch contract](../../../../contracts/README.md#batch-queue-jobs)

## Cancel a waiting delivery

`Queue::cancel` removes a receipt for its owning app and retains the saved
run in one MariaDB transaction. Use `RedisQueueDriver::cancel_with_run_store`
with the same run store for Redis. Retry the delivery ID after a persistence
error to settle the broker receipt.
[Shared cancellation contract](../../../../contracts/README.md#cancel-a-waiting-delivery)

## Prune recorded job history

Call `initialize_job_run_history` from database setup and use `prune_job_runs`
with a `JobRunRetention` policy from scheduled maintenance. Each batch
removes expired runs and their diagnostics in a transaction. Completed and
cancelled runs accept per-type windows. Failures share a separate window.
Existing delivery and replay records have their own lifecycle.

```rust
let mut policy = JobRunRetention::default();
policy.job_types.insert("SummaryTick".into(), 7.0);
let deleted = prune_job_runs(&database, &policy, SystemTime::now()).await?;
```

[Notes guide](../../../../docs/EDITION.md#prune-recorded-job-history) · [Shared retention contract](../../../../contracts/README.md#prune-recorded-job-history)

## Async concurrency and distributed claiming

`WorkerOptions::concurrency` bounds concurrently executing handlers (default 16).
Each slot takes consecutive deliveries up to `max_jobs_per_tick` and then
waits for its configured interval. The default batch contains up to five
attempts. A slot still in its batch can take another job as soon as it settles
the current attempt. `queues` selects named delivery queues. Push-enabled
pools use commit notifications and stored deadlines when idle. Other MariaDB
pools use their configured idle interval. Redis uses backend readiness after
a full batch and blocks on its existing stream while idle.

`worker_records(stale_after)` reads up to 500 worker observations from the
last day. Each record includes invocation identity, host and process, queue
selection and exclusions, capacity, minimal active delivery references, terminal
counts and timestamps. Graceful shutdown records the stopping and stopped
phases. A stale heartbeat classifies an active phase as offline. Inspect these
records from an authorized operations handler. Observations carry only
operational metadata. Delivery ownership continues through the queue lease.
Run `Queue::expand_worker_schema` when upgrading an existing installation.

A claim selects one unlocked eligible row and commits a fresh ULID lease
using MariaDB time. Each claim consumes an attempt, including recovery after
an abandoned lease. The transaction ends before the handler starts, so
handlers can await I/O without holding a claim connection or lock.

MariaDB error 1213 confirms rollback. The queue retries the entire claim or
atomic write up to four times with backoff, preserving its arguments and token.
Renewal and outcome deadlines still apply. Uncertain writes recover through
lease expiry or dispatch idempotency.

The worker renews the lease while its handler awaits. Completion, retry, deferral
and failure require the exact token **and an unexpired lease**. A stale worker
cannot change a replacement attempt. Failed renewal or lost ownership cancels and
drops the local async handler without committing an outcome. A continuous worker
backs off after connection failures and resumes through the same pool. Stored
leases control recovery when a settlement is uncertain. Other operational
failures drain admitted work and return an error.

This is **at-least-once execution**. Fencing protects queue state, not external
side effects already sent to another provider. Handlers must use stable job IDs,
provider idempotency keys, conditional writes or domain-specific deduplication.
A process crash after an external effect but before completion can repeat work.

## Outcomes, timeouts and panic handling

Handlers return `JobOutcome`:

| Outcome | Durable behavior |
| --- | --- |
| `Success` | Retain a succeeded delivery. |
| `Retry(reason)` | Consume the current attempt and requeue after the stored fixed delay, or fail when exhausted. |
| `Defer { delay, reason }` | Restore the consumed attempt and reschedule, for example after provider rate limiting. |
| `Fail(reason)` | Record a terminal failure immediately. |
| `Cancelled` | Return to pending without consuming a try. |

The default policy lets the replacement run after any expired attempt.
A returned ordinary error then applies the try budget. A deliberate deferral
restores the try and remains eligible for another claim.

Set `DispatchRequest::fail_on_expired_final_attempt` to end an abandoned final
attempt. Attach `JobDefinition::recover_exhausted` to reconcile application
state for that policy. The callback receives the replacement's `JobContext`
and follows the normal lease, timeout and cancellation rules. Its success
records a failed delivery.
An error defers recovery with the job's retry delay, with a 100 ms minimum,
and keeps the ordinary attempt budget exhausted. Make recovery idempotent
so an interrupted acknowledgement can safely run it again.

Run `Queue::initialize` during upgrade maintenance to add the policy column.
Previously accepted jobs keep their final-expiry settlement rule and dispatch
identity. A repeat of a newer idempotency key must supply the same policy.

The handler factory and future execute inside a fresh request context. A panic
is caught and recorded as a generic terminal handler failure; panic payloads are
not copied into the durable error field. A configured job timeout cancels the
handler and uses ordinary retry policy. The queue persists fixed and adaptive
retry policy, retry deadlines, attempt counts and chains.

## Shutdown and blocking operations

`Worker::run(stop)` ceases starting claims after cancellation. It observes any
database claim already in flight and includes that accepted delivery in its drain;
dropping a database query would not prove the server stopped executing it. Database
operation timeouts govern that wait; `drain_timeout` starts after the claim settles
and is not a hard wall-clock limit for the whole shutdown. It continues
renewing leases while waiting for active jobs, and then signals each handler's cooperative
`context.cancellation`. After the cancellation grace, remaining asynchronous
handlers are dropped. Their supervisors continue lease renewal until any
already-started native work ends,
then release/fail the consumed attempt. No handler future or supervisor is detached.
A crash or failed persistence leaves a lease to expire for recovery.
`run_once()` uses the same renewal/outcome path for at most one delivery.

Every worker/task holds a runtime operation permit. Runtime close refuses new
operations and waits for permits; the host should first stop its scheduler and
workers, then close its runtime session, and finally close shared host services.
An abruptly dropped runtime leaves an unclean durable marker for explicit
operator recovery, preventing installation from guessing it is safe to migrate.

Async does not make CPU loops or synchronous filesystem/network APIs nonblocking.
Use `context.blocking.run(move || ...)` for bounded native work. Its independent
semaphore defaults to four closures, while I/O concurrency remains independently
configurable. Started closures hold their lane slot and runtime permit until they
finish, even if their async caller is dropped. Rust cannot forcibly stop a started
native closure: use bounded operations and cooperative cancellation in long loops.

Every outcome, including cooperative cancellation, forced shutdown and handler
timeout, retains and renews the lease while that handler's already-started native
work finishes, before recording success or scheduling another attempt. This does
not wait for another job's native work. Worker shutdown waits for all native closures before returning;
therefore the async drain deadline does **not** impose a hard deadline on arbitrary
blocking code. Process termination or lost leases can still duplicate external
side effects; the at-least-once rule always applies.

## Verification

`packages/app/src/queue/tests/runtime.rs` runs against disposable real MariaDB schemas.
It proves independent-pool claiming and stale fencing, terminal deduplication,
retry/deferral/panic outcomes, concurrent sleeping handlers and immediate slot
refill, live heartbeat protection, stop/drain/hard cancellation, incompatible
versions, active-handler lease loss, separately bounded blocking work and native
work continuing safely through async deadlines and both shutdown phases. The local
test database URL is required; missing infrastructure is a test failure, not a counted skip.

Cluster autoscaling and historical row retention tooling remain open.
Additional machines need compatible app code, access to the queue
database and access to the resources their jobs use. The integration tests run
on a single host with disposable databases.
