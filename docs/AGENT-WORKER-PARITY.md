# Agent and worker verification

Checked locally on 21 December 2026 against Rust base `b481d6d`, Go
`1b9dd8a` and TypeScript agent contracts through `5e2318d`. The Rust work
is unpublished. All providers were simulated. MariaDB, Redis, HTTP, the
queue worker and the Notes command gateway ran locally.

## Can the workers share Redis?

On 22 December 2026 the TypeScript compatibility branch passed all nine
producer and worker combinations with Go and Rust v0.1.0. The test ran
against both TypeScript source and a clean installation of local tarballs.
The three workers then claimed distinct jobs concurrently on one Redis
queue. All retained results matched and no pending or failed jobs remained.
The TypeScript fix is local. App 0.1.1 still needs an isolated prefix.

The relay starts in Go, passes through TypeScript and then reaches Rust.
The same job must retain its ID, payload, attempt count and reservation rules.
The test also checks failure inspection, replay, delay and result receipts.

| TypeScript peer | Go peer | Rust peer | Result |
| --- | --- | --- | --- |
| TypeScript change `4cc04e4`, source and local packages | 0.1.0 | 0.1.0 | Nine pairs, concurrent drain and relay passed |
| Local contract preview, Redis driver SHA-256 `329d30298f2bc55d6b6e4569d461bde280c85ecf12e5696a9886a7d4ea33ce2a` | 0.1.0 | This branch | Passed all four Redis tests |
| Source `4b01ed2`, queue unchanged through `5e2318d` | 0.1.0 | This branch | TypeScript rejected the Go job during claim |
| App and Pure 0.1.1 from local npm release archives | 0.1.0 | This branch | Same failure during claim |

The two failing drivers require an ID in the decoded job record. They throw
`Redis queue job record is missing an id.` before Rust receives the job.
The new driver uses the Redis hash field for the ID. Jobs from App 0.1.1
were consumed on their first attempt for ready and delayed work. An active
reservation remained protected until expiry and was recovered on attempt two.
The rollback rehearsal routed new work to a separate legacy prefix while
compatible workers completed the upgraded backlog. Repeat the matrix and
relay using the released TypeScript package before enabling a mixed pool.

## What the tests cover

| Boundary | Evidence |
| --- | --- |
| Provider transport | [Shell fixtures](../packages/app/src/ai/tests/commands.rs) check output limits, call identity, unseen output, timeout and cleanup. [Document fixtures](../packages/app/src/ai/tests/documents.rs) exercise provider account selection and picture placement. |
| Worker handoff | [Queued agents](../packages/app/src/ai/tests/queued.rs) cover ownership, an injected SQL rollback, simultaneous interrupts, ordered follow-ups, and stale replies through independent stores. A two-slot worker finishes unrelated work while the first model is blocked, then drains the successor. |
| Private attachments | [Word fixtures](../packages/app/src/media/tests/document_images.rs) cover shared first-read IDs, repeated and missing body pictures, header exclusion, alternative text, surrounding text, limits, cross-library denial, rollback and deletion. |
| Notes | [Conversation restart](../apps/demo/tests/application_conversations.rs) verifies guidance already read and ownership boundaries. [Unix gateway](../apps/demo/tests/workspace_command.rs) checks child exit on wait, stop and turn completion. |

The full local preview run passed 347 checks, including the opt-in shared
fixtures. A further test then verified a late direct reply after two successor
jobs had completed through a separate store. Both Notes integration tests
passed separately. The minimal Notes build passed `cargo check` with default
features disabled.

The Notes CLI also ran `cargo build --offline --locked -p db3-demo --features redis-queue`
through an operator gateway. The build took 62 seconds under concurrent load.
The gateway intentionally waited a further 31 seconds. The agent checked in
at 30 seconds, then received only the new output and exit code zero at
93 seconds. These timings describe a functional test under load.

## Reproduce the tests

Use a disposable MariaDB instance, an isolated loopback Redis instance,
and a local checkout of the shared contract bundle. The TypeScript peer
must resolve the intended App and Pure packages. Set `DB3_GO_CHECKOUT` to
the Go framework root including its Redis module. Keep that module pinned
to the selected framework revision. Record the installed versions and hash
of the actual TypeScript driver before reporting compatibility.

```sh
export DB3_TEST_DATABASE_URL='mysql://test:test@127.0.0.1:3306/mysql'
export DB3_TEST_REDIS_URL='redis://127.0.0.1:6379/0'
export DB3_CONTRACTS_DIR='/path/to/typescript/contracts'
export DB3_GO_CHECKOUT='/path/to/framework-go'
export RUST_MIN_STACK=16777216
export DB3_RUST_CHECKOUT="$PWD"
sh "$DB3_CONTRACTS_DIR/redis-workers/verify.sh"
cargo test --locked -p db3-app --features redis-queue --lib \
	--test ai_runtime --test ai_queued --test media_runtime --test spreadsheet_rows \
	--test queue_runtime --test queue_redis --test scheduler_runtime \
	--no-fail-fast -- --include-ignored --test-threads=1
cargo test --locked -p db3-demo --features redis-queue --test demo_application \
	--test workspace_command -- shared_notes_conversation_survives_restart \
	notes_reaps_workspace_children --test-threads=1
cargo check --locked -p db3-demo --no-default-features
```

The [AI service guide](../packages/app/src/ai/README.md#interrupt-a-turn-for-a-waiting-message)
explains the writer fence and callback order. Follow the
[media installation steps](../packages/app/src/media/README.md#word-document-pictures)
before deploying any future build. Metered provider settlement across processes,
Windows descendant cleanup, and application scheduler migrations remain open.
