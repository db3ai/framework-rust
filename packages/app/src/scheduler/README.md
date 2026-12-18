# Durable interval and daily scheduler

The scheduler records UTC occurrences and dispatches versioned jobs to the same
application queue used by ordinary HTTP and console work. Choose
`QueuedScheduler` to advance on worker claim and skip elapsed slots. Choose
`Scheduler` to process missed intervals with bounded catch-up.

`AppDefinition.schedules` supplies stable schedule names, local jobs, exact payload
versions and positive intervals. App authors attach immutable JSON payloads with
`ScheduleDefinition::with_data` and select a named queue with `on_queue`. The
installed `RuntimeSession` resolves these contributions to fully qualified names;
`runtime.active_apps().schedule_bindings()` collects their payload and queue policy
without repeating an app's schedule list in the host. Hosts may customize those
bindings to set retry policy. There must be exactly one `ScheduleBinding` for each
active schedule; unknown, missing or duplicate bindings and incompatible
queue/runtime snapshots fail before SQL.
Use `for_bindings` when the host assigns different policies to explicit
subsets of its active declarations.

`ScheduleDefinition::daily_at(name, job, version, "HH:MM", "Europe/London")`
declares an IANA local daily minute instead of an interval. Nonexistent spring
minutes are skipped; both UTC occurrences of a repeated autumn minute are kept.
Daily definitions include time and timezone in the immutable fingerprint and
use the same durable occurrence/queue reconciliation as intervals.

## Resolve a submitted local time

Use `resolve_local_datetime(local, zone, TimeDisambiguation::Reject)` to validate
a proposed one-off schedule. `Earlier`, `Later` and `Compatible` apply the
shared daylight-saving policies. `calendar_date_in_timezone` projects the result
for a local calendar. Both helpers use the scheduler's existing IANA timezone
database and need no queue or application database.
[Edition guide](../../../../docs/EDITION.md#resolve-a-local-scheduled-time)

## Keep one future job

Initialize both schemas during maintenance. Register the job handler and its
schedule through the normal installed app definition. Use
`ScheduleDefinition::every_minutes` for an interval from 1 to 30 that divides
60, `hourly` for the UTC hour, or `daily_at` for a local time.

```rust
let schedule = Arc::new(QueuedScheduler::new(
	Arc::clone(&runtime),
	Arc::clone(&queue),
	runtime.active_apps().schedule_bindings(),
)?);
schedule.keep().await?;
let worker = schedule.bind_worker(worker);
let report = worker.run(shutdown).await?;
```

Each future occurrence and its delayed job commit as one transaction.
Competing workers reuse the same job ID. The worker prepares the next future
run when it claims the current one, including after downtime. If that
preparation fails, it defers the claim and preserves its attempt budget.
Call `run_now` for an additional delivery and `occurrences` to get the
queue job IDs for administration. The delayed scheduling policy has its own
configuration fingerprint. Use a fresh schedule identity when migrating a
previously recorded catch-up definition to delayed scheduling.

`create_scheduler_commands` adds list, run and history to the normal CLI
registry of an installed host. Use `create_scheduler_commands_for` for a
catch-up scheduler and an optional delayed scheduler in the same runtime.
Each definition belongs to one scheduler. `history` reads status, attempts
and the latest diagnostic from the queue without loading job payloads.
The app manager retires unstarted manual and delayed deliveries when an
offline install removes their exact job contract or when the app is uninstalled.
The app state and retired receipts commit together. For custom maintenance
use `cancel_waiting` on configured delayed definitions by literal job prefix
and `queue_next_runs` to restore future slots when appropriate.
[App maintenance and runtime admission](../apps/installation/README.md)

## Run bounded catch-up

`Scheduler::run_now` commits an immediate queue delivery and its receipt
together, then signals the worker. Manual runs have distinct identities
from recurring slots. Both can run in the same UTC second, and existing
workers keep using the same recurring checkpoint and binding.

```rust
use std::sync::Arc;
use db3_app::queue::Queue;
use db3_app::scheduler::{Scheduler, SchedulerOptions};

// Before admitting runtimes, initialize app and queue metadata, then:
Scheduler::initialize(&database).await?;
// Install reviewed apps explicitly through AppManager before runtime startup.
let runtime = manager.start_runtime().await?;
let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
let scheduler = Scheduler::new(
	Arc::clone(&runtime),
	queue,
	runtime.active_apps().schedule_bindings(),
	SchedulerOptions::default(),
)?;
let report = scheduler.tick().await?;
// `report.enqueued` means accepted/acknowledged occurrences, not finished jobs.
runtime.close().await?;
```

Infrastructure initialization acquires the shared app maintenance guard and
refuses all active or unclean runtime markers. It creates only framework-owned
`db3_schedule_definitions` and `db3_schedule_occurrences`. App boot never applies
schema changes. Each tick holds a runtime permit through all database and queue
operations, so graceful runtime close cannot unregister while that work remains.

## Catch-up coverage and restart

Intervals are aligned to whole Unix UTC seconds. With a ten-second interval, due
instants are `...100, 110, 120...`. First use atomically establishes coverage at
the interval containing that tick: a first tick at 103 dispatches occurrence 100,
without attempting every occurrence since 1970. Every later tick resumes from
the retained checkpoint. A restart at 145 covers 110, 120, 130 and 140.

`tick()` reads database time so scheduler machines do not need perfectly matched
local clocks. `tick_at(unix_seconds)` supplies an explicit clock for deterministic
tests and controlled catch-up. Checkpoints only increase; a clock moving backward
cannot replay acknowledged coverage or erase progress.

`SchedulerOptions.max_occurrences_per_tick` bounds total occurrence work across
all schedules. Each round considers one occurrence from each schedule and rotates
the starting schedule between ticks. A slow or heavily backlogged name does not
always consume the first available budget. `TickReport.has_backlog` tells the host
whether later ticks have more due work. Boundaries are calculated directly from
intervals; the scheduler does not scan every elapsed second.

## Catch-up replicas and dispatch recovery

Each schedule has its own immutable configuration fingerprint and monotonic
checkpoint. Every occurrence first gets a durable `pending` record keyed by
schedule identity and due instant. Queue dispatch uses a deterministic idempotency
key containing that identity and instant. Only after the queue accepts a stable
job ID does the scheduler mark the occurrence `enqueued` and advance coverage.

If the process fails after queue acceptance but before acknowledgement, another
tick repeats the same request with the same key. The queue returns the original
job ID, including when the job has already completed, because terminal queue rows
retain deduplication identity. A pending occurrence blocks app maintenance until
its dispatch is reconciled. An enqueued occurrence records acceptance; inspect
the queue to learn whether its job succeeded or failed.

Replicas may evaluate overlapping time ranges. Unique occurrence rows and durable
queue keys collapse them into one accepted job, then `GREATEST` advances the
checkpoint without a stale replica moving it backward. No scheduler database
lock or transaction is held while calling queue dispatch, and no handler/network
provider runs inside a tick. This guarantees deduplicated queue acceptance under
the retained-key contract, not exactly-once external side effects by job handlers.

## Catch-up changes, uninstall and retained history

The persisted fingerprint includes structured owner, schedule name, target job,
payload version, interval, canonical JSON payload, queue, retry budget and delay.
Changing these under an existing schedule identity fails closed; old checkpoints
must not be reinterpreted as coverage for different work.

The supported change path in this increment is to stop/drain runtimes and pending
work, release a new stable schedule identity (for example `hourly_v2`), then
install the reviewed app release. The new identity begins at its first current
interval. Old definitions and occurrences remain as history. Automatic history
reset or in-place schedule configuration migration is not implemented.

Uninstall retains definitions and occurrences. Reinstalling the same compatible
schedule resumes its checkpoint and catches up across the inactive period in
bounded chunks. Choosing to skip that period requires a reviewed new identity;
the framework does not silently discard missed work. Removed app code contributes
no active schedule, so retained metadata alone cannot enqueue jobs.

## Catch-up process lifecycle and limits

`run(queue::Cancellation)` uses the database clock and sleeps until the next
actual due occurrence or the configured polling ceiling. Completed work time is
subtracted from the delay, so a long ceiling does not delay a short schedule.
Idle waits retain no database connection. Cancellation lets the current tick
settle. Stop the loop before calling `RuntimeSession::close()`.
Connection failures back off for up to four seconds between failed attempts and
resume from stored coverage. Other errors return to the host. Pending records
allow recovery after abrupt termination.

Current execution supports durable intervals, IANA daily schedules and queued jobs.
General cron syntax, short inline scheduled calls, retention compaction,
in-place definition migration and a monitoring UI are not implemented. There is
no automatic deletion of history or completed queue deduplication keys. Storage
retention policy must preserve the recovery semantics described above.

## Verification

The service has pure identity/arithmetic tests and real MariaDB integration tests
in `packages/app/src/scheduler/tests/`. They exercise bounded restart
catch-up, competing replicas, correct job ownership/version, checkpoint monotonicity,
configuration drift, budget fairness and cancellation. A real database trigger
forces acknowledgement failure after queue acceptance, then recovery verifies
that exactly the original accepted job is retained. The shared fixture requires
an explicit local disposable-database account and cleans up after test failures.
