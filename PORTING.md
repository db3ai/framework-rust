# Application framework porting map

The target is reusable behavior in TypeScript `packages/app`. Rust ownership,
traits and async execution shape the API; matching TypeScript spelling is not a
goal. Each newly ported service records the reviewed source and behavioral
contract in its own `CONTRACTS.md` before implementation, and keeps tests in its
own `tests/` directory. TypeScript is a read-only reference, not a runtime or
build dependency.

This is now a broad runnable framework implementation, including AI and a Vue
application. **Complete TypeScript feature parity is still unfinished.** The
remaining work below is part of the port. [Section interfaces](docs/INTERFACES.md)
provide the compact API overview; [service verification](docs/SERVICE-VERIFICATION.md)
records the latest tests and browser evidence.

## 0.2.0 candidate · 25 December 2026

The candidate includes the command, worker and Word image changes below.
Four command tests and two document image tests passed locally. Validate
the published Git dependency separately from these source tests. The Redis
results below cover the previous release only.

## Rust agent and worker checkpoint · 21 December 2026

Local development on the 0.1.0 base. No release tag has changed. The
[verification notes](docs/AGENT-WORKER-PARITY.md) identify the exact Redis
driver combinations tested, including the 22 December follow-up.

- [x] Echo an optional shell output request while enforcing local stream limits.
- [x] Let a coding turn wait for or stop long commands. Release outstanding
  tasks and Unix process groups on exit. Exercise the Notes build and CLI.
- [x] Carry authorized, ordered Word pictures into the Responses request and
  retire their private media with the document.
- [x] Interrupt unread guidance exactly once, including a failed enqueue,
  two competing callers, stale direct replies and a two-slot worker.
- [x] Verify the updated TypeScript source and local tarballs with Go and Rust
  v0.1.0 on one Redis queue. All nine producer and worker combinations passed.
- [x] Repeat with published TypeScript App 0.1.2, Go v0.1.0 and Rust v0.1.0.
  All nine combinations passed. Keep App 0.1.1 on its own prefix.
- [ ] Verify interruption during metered calls across separate hosts, including
  lost acknowledgements, and agree the cross-edition picture budget.
- [ ] Qualify the remaining computer-use adapter and application-specific
  worker migrations before claiming full parity.

## Architecture and repeatable apps

- `db3-app` owns the host, services, request context and behavior.
- `db3-http-axum` translates buffered/streaming HTTP and WebSocket contracts to
  Axum. HTTP handlers can observe request cancellation. The host stops
  admission and drains accepted requests when stopping.
- Every root or child `AppDefinition` contributes the same routes, commands,
  versioned jobs, schedules, models, immutable migrations, client metadata and
  children. Shared services and pools belong to the host `App`.
- `/crm/reports/controller/action`, `crm:reports:command`, `crm.reports.Model`
  and `crm__reports_table` derive from a validated structured namespace. Apps
  can ship in the workspace or as external compiled crates.
- Compiled code availability, durable installation, process activation and the
  selected client build are distinct states. Native inclusion/removal requires
  rebuilding; uninstall does not erase application data.
- Provided framework resources and explicit callbacks share owned reverse-order
  shutdown. Cancelling a shutdown observer does not cancel cleanup.

See [app contracts](packages/app/src/apps/README.md) and
[installation contracts](packages/app/src/apps/installation/README.md).

Notes has explicit `--migrate`, `--web` and `--worker` process roles. The local
Cloud renderer fixture adds timestamps in 0.1.2 while 0.1.1 serves edits. It
restarts the 0.1.1 binary on the expanded database and reads notes from both
versions. The ARM64 and emulated AMD64 Linux images also run the same migration
and worker commands over a private MariaDB network. The worker completes a
simulated AI summary, and a replacement web container retains the private note
and file. Deployed cluster and Studio toolchain coverage remain open.
[Rust release roles](docs/EDITION.md#run-release-roles-locally)

Packaged features can expand with admitted older web and worker processes
still running. The interrupted migration fixture keeps the serving version
available, checks staged target and checksum on repair, and admits both
versions after the expansion verifies.
[Shared expansion contract](contracts/README.md#expand-a-schema-before-replacing-the-runtime)

The `--agents-list` command emits code and file agents in the version 1 catalogue
before loading app settings. The Note Review fixture reads the same files in all
three editions and binds an app tool through the normal durable agent runner.
`format_agent_files` prepares the same repository bytes and revision as TypeScript.
The folder store checks revisions when creating, replacing and removing agents,
uses the shared filesystem guard and recovers interrupted edits. `AgentSpec`
binds application instructions and tool selectors over the current file revision.
Notes exercises this through the durable native runner. `agents:run` streams
the acknowledged question, tool activity and text from that same runner and
resumes an owned conversation in a separate process.
[Release catalogue](docs/EDITION.md#list-a-releases-agents)

## Implemented service paths

“Implemented” means the named path has real behavior and service-owned tests;
it does not mean every corresponding TypeScript leaf is finished. Paths below
are relative to `packages/app/src/` unless they name another crate.

| Section | Implemented behavior | Detailed contract |
| --- | --- | --- |
| Host/config | Typed immutable config, live typed environment readers, lazy/shared/app-scoped services, explicit provision and owned shutdown | `server/`, `config/CONTRACTS.md` |
| Events/health | Awaited typed listeners, atomic once and unsubscribe, and committed Notes invalidations. Concurrent checks with the shared readiness response and safe failures | `events/CONTRACTS.md`, `health/CONTRACTS.md` |
| HTTP | Atomic exact and named path registration, explicit methods/errors, isolated context/auth setup and deferred streams, bounded uploads/downloads/SSE | `http/CONTRACTS.md`, `packages/http-axum/` |
| Application URLs | Configured public bases and browser-compatible references share a fixture with Go and TypeScript. The Notes recovery worker uses the configured browser origin. | [Edition guide](docs/EDITION.md#build-application-links) |
| Database connections | Database URLs and individual settings feed the native SQLx pool. Source and installed Notes verified three concurrent UTC sessions at the configured limit on a MariaDB server set to UTC+05:45. The web role saved a note by URL and a worker counted it using the individual settings. | [Edition guide](docs/EDITION.md#configure-a-database-connection) · [Connection evidence](../data-database-pool-compatibility-v2.json) |
| Local application key | Reuses inherited or persisted keys, provisions a missing key, and reads the same settings in Notes web and worker processes. | [Edition guide](docs/EDITION.md#prepare-an-application-key) |
| Encrypted model settings | Rust, Go and TypeScript read each other's stored values. The fixture checks optional clearing, required writes, private request rules and omission from Cloud metadata. Notes uses an encrypted workspace key after web replacement. | [Edition guide](docs/EDITION.md#store-encrypted-model-settings) · [Workspace workflow](docs/EDITION.md#email-a-workspace-memo) |
| Apps/install | Recursive contributions/dependencies, durable maintenance ledger, immutable assets, retained-data uninstall, lifecycle hooks, scoped plugin activation with route gating, runtime admission/drain/recovery and authored rollback | `apps/`, `apps/installation/README.md` |
| Commands | Typed options/aliases/help, detached discovery, source generation, cooperative workers, owned cleanup, JSON console and scripting console with native model saves | `cli/README.md` |
| Described routes | OpenAPI and Markdown projection, native input decoders, scoped tool calls, private file streams with version history and managed upload metadata. The Notes browser reads the live route's extensions and byte limit. | `apps/README.md`, [Managed uploads](docs/EDITION.md#choose-managed-upload-types) |
| Records | Nineteen concrete fields, per-record state, guarded fill/projections, secrets, behaviors, transactions/savepoints/row locks, soft deletion, bulk queries and batched relations | `db/README.md` |
| Migrations | Risk-gated immutable install/rollback plans, pending-before-DDL ledger, inspected repair, typed model planning and feature-owned source generation | `db/migrations/README.md`, `apps/installation/README.md` |
| Validation/serialization | Typed and shorthand request rules, shared Notes write checks, field-owned rules, exact stored names, numeric-key diagnostic order for constructor objects and saved state, paths for overflow and excessive nesting, binary64 saved numbers, and bounded current-record restoration with safe numeric IDs. The shared wire test exercises both the source crate and the crate installed in Notes. | `validation/CONTRACTS.md`, `serialization/README.md` |
| Security/auth | Node-compatible AES-GCM and scrypt, durable accounts and providers, revocable sessions, transactional password recovery and sealed mail, suspension, linking, signed Google proofs and provider metadata, authenticator and recovery-code sign-in, transactional account merge, and request-local identity | `security/README.md`, `auth/README.md` |
| App-owned two-factor records | Field behavior runs during enrollment and verification. Removal observes the accepted proof within the account transaction. Shared source and package tests cover refused transitions and adoption of older enrollments. | [Edition guide](docs/EDITION.md#extend-the-two-factor-model) |
| Logging/devtools | Configured console, append-only file and Devtools destinations with shared record fields. Correlated HTTP diagnostics, bounded redaction and ordered shutdown | `logging/CONTRACTS.md`, `devtools/CONTRACTS.md` |
| Queue/workers | MariaDB durable dispatch/claims, lease renewal/fencing, retry/defer/fail, cancellation, continuously refilled async slots and a blocking lane. Redis preserves unrepresentable saved data through terminal failure and replay. | `queue/README.md` |
| Scheduler | Durable UTC intervals and IANA daily/DST rules, one-off local time resolution, delayed jobs with advancement on claim, manual runs, replica deduplication and bounded catch-up | `scheduler/README.md` |
| Cache | Named stores, portable configuration and key trimming, larger JSON writes and factory results, memory LRU with snapshots or shared handles, Redis/Valkey storage, value-derived expiry and refresh, acknowledged invalidation, selectable factory publication, scoped clear, Redis failure policies and bounded shutdown | `cache/CONTRACTS.md` |
| Storage/media | Disk discovery merges known names before adapter initialization. Configured drivers open asynchronously, retry failures and accept explicit replacements. Named local and S3 disks resolve portable paths, return bounded bytes and text, release interrupted reads, list retained keys, confirm copies and moves, and clean multipart failures. S3 deletion reports presence at HEAD after a confirmed DELETE. Local copies and moves preserve Unix permissions when replacing a file. Notes retains attachment disk bindings and browser placements across restarts. Media supports scoped folders, numbered placements, revisions by item ID, pending-upload repair, bounded image variants and paged CSV, TSV and optional XLSX reads. | [Storage](packages/app/src/storage/README.md) · [Media](packages/app/src/media/README.md) |
| Communications | Explicit and environment-selected file/Resend/Mailgun transports. Notes verifies scoped inboxes, preferences, unread-gated mail, one-off records, simulated refusal and Resend retry identity across replacement. | `mail/README.md`, `notifications/README.md`, `in_app/README.md` |
| Network | Guarded HTTP(S), checked connect-time DNS/redirects, credential stripping, exact origin scope, decoded-body budgets, total deadline and Nginx route inventory. Notes exercises imports, browser transport and local configuration inspection. | `network/README.md`, [Notes edition guide](docs/EDITION.md#import-a-linked-note) |
| WebSockets | Origin preflight, fresh session and machine authorization, local presence, worker publishing and a browser module built from the TypeScript client. Axum reserves shared and public capacity before upgrade. The shared Notes case verifies competing tabs, serial actions with a pending limit, independent outbound bytes, payload limits and bounded shutdown. Notes also verifies owner updates, machine scope and credential revocation. The room test checks guest, session and grant access, chat, drawings and replay after web replacement. | [Socket limits](docs/EDITION.md#bound-websocket-resources) · [Realtime guide](docs/EDITION.md#realtime) |
| Web Push | Optional P-256 service for account-owned subscriptions, a stable app-derived signing key and encrypted HTTPS delivery. Notes enrols and removes devices in Chromium. A separate worker sends the unread review, skips the read review and retains the receipt through web replacement. | `docs/EDITION.md#send-a-web-push-notification` |
| Intercom | Named events and direct Messenger messages through the fixed provider API. Notes confirms the saved user and application origin. Source and fresh packages verify contact creation, malformed and ambiguous responses, HTML escaping, redirects, and a single delivery deadline against a simulated provider. | [Notes guide](docs/EDITION.md#send-an-intercom-notification) · [Compatibility evidence](../intercom-notifications-compatibility-v2/compatibility.json) |
| AI | Compatible HTTP providers with app-owned CA bundles, SSE, structured output/embeddings/images, bounded tools/agents, audit/cost/budget hooks, durable conversations/FIFO queued runs/fencing/stop/attention and SQL rate limits. Shared Notes cases cover priced and unpriced usage, model context measurements, compaction, snapshot recovery on browser reconnect and continuation after a context-limit failure. | `ai/README.md` |
| Flows | Versioned graph contracts, source revisions, nested snapshots, durable runs, replay and lease-checked step logs. Agent steps use registered tools and typed replies to choose named exits. | [Flow guide](docs/EDITION.md#run-an-agent-in-a-workflow) |
| SSR | Server-only documents, request-local head, Vite-format asset manifests, paired-build hydration and bounded embedded QuickJS/Vue execution. Notes verifies private HTML, canonical and social metadata, JSON-LD, public cache policy and a scoped noindex 404. The public guide serves hashed CSS, and the Vue renderer reports used modules for stylesheet selection. | `ssr/README.md`, `packages/ssr-vue/README.md` |

## One application across web and workers

Queue and scheduler use the same application definitions, models, configuration,
authorization and services as controllers. Dispatch acknowledges durable
acceptance, not completion. Workers resolve registered named payload versions,
claim fenced leases and record success, retry, deferral or terminal failure.
Compatible instances may run on several machines against the same queue and
required storage. No process is created per job.

Workers refill free slots as jobs finish instead of waiting for a whole batch.
Async handlers release database connections before external I/O. Blocking CPU
operations use bounded native lanes. Leases protect queue state; domain/provider
effects still need idempotency because delivery is at least once. Payload
compatibility belongs to application releases. Cold starts and sleeping processes
remain outside scope.

MariaDB backs the installed-app worker, scheduler and transactional dispatch.
The Notes operator console lists and manually runs schedules from installed
feature crates. Manual runs commit with their queue delivery and leave
recurring checkpoints intact. The shared native package case checks the
previous feature version's worker and retained history after removal.
The optional `redis-queue` driver implements durable Redis/Valkey acceptance,
claims, renewal, retries, cancellation and terminal failures. The first claim
uses the stored attempt count with the application payload left opaque. A
successful Redis chain settles the parent and admits its successor under one reservation.
The mixed Notes fixture rotates all three editions through dispatch, recovery
and successor execution. Redis integration with installed-app worker pools
and administration remains open.

## Comparable application

[`apps/demo`](apps/demo/README.md) composes an installed `demo` app with real
MariaDB auth/records/AI state, eight async worker slots, interval scheduling,
private media, inbox/mail previews, flows, serialization and authorized live
updates. One Vue tree produces server HTML and browser hydration; Rust executes
the prebuilt server bundle in isolated bounded QuickJS runtimes. No Node process
is needed at runtime.

The default AI is explicitly labelled **Demo provider**, deterministic and free
of external calls. Real HTTP providers have independent fixture tests; paid live
calls require explicit configuration. Demo notifications are best-effort after
commit, not a transactional outbox. This proves functional composition, not a
matched a production application performance benchmark or complete application parity.

## Remaining parity work

The configured logger accepts an explicit list of console, file, Devtools,
custom and email routes. The Notes journal uses the same redacted records as
the file destination and saves error mail locally when an outbox is configured.
[Logging guide](docs/EDITION.md#configure-application-logs)

Described actions support a route-owned request body privacy policy. The
Notes workspace memo uses it in the Axum exchange monitor for development
and production. [Application logging contract](contracts/README.md#application-logging)

The configuration fixture runs through each edition's environment parser
and settings repository. Notes validates its captured upload limit when
assembling the web role and feeds it to uploads, captures and illustrations.
[Startup configuration contract](contracts/README.md#read-application-configuration)

Billing records owner-scoped resource spans and counted receipts and calculates
a month-to-date preview with the same Notes console cases as TypeScript and Go.
[Metered usage contract](contracts/README.md#preview-metered-usage)

Monthly closes save an owner-scoped invoice. Notes exercises hosted card setup,
the customer portal and Stripe off-session collection across editions. Draft
binding keeps interrupted attempts on the same invoice after request keys expire.
The simulator also covers complimentary invoices and concurrent close.
[Monthly invoice contract](contracts/README.md#collect-metered-invoices)
[Hosted billing contract](contracts/README.md#open-stripe-billing)

The account policy checks saved cards, signed projected spend, the first
invoice allowance and grace expiry. Refunds preserve history, and disputes
and fraud warnings suspend access. The signed Stripe endpoint resolves saved
cards and reversals through Stripe, and uses durable receipts for replay.
Hosted credit pack checkout grants credits once for paid and no-cost
purchases. Notes verifies scoped wallets, coupon rollback, refunds, and an
early dispute. Saved-card purchases use the same receipt and reversal rules,
with a bound draft and a key for retries. Each edition can refill an opted-in
wallet after a debit. The Notes test checks overlapping spends, authentication,
declines and lost responses. Notes also changes or cancels a metered plan,
buys the first month through Stripe Checkout and starts billing the following
month. The plan fixture verifies paid and no-cost Checkout, allowance rollback,
listener retry, refunds and renewal grace.
[Billing policy contract](contracts/README.md#check-billing-standing-and-spend)
[Signed invoice contract](contracts/README.md#receive-signed-invoice-events)
[Credit pack contract](contracts/README.md#buy-a-credit-pack-with-stripe)
[Saved-card pack contract](contracts/README.md#buy-a-pack-with-a-saved-card)
[Automatic refill contract](contracts/README.md#refill-a-wallet-automatically)
[Billing plans contract](contracts/README.md#start-a-billing-plan)

Prepaid wallets support expiring grants, holds, increasing settlement,
repayment of outstanding debt and refunds. Monthly allowances issue once at
first access, with calendar and anchored renewal dates, proration and pause
and resume. Queued Notes checks spendable credits, reserves them at the
managed HTTP boundary and applies per-run output ceilings. It settles saved
usage on success, failure and Stop. Recovery can finish terminal billing
after lease expiry. Direct Notes uses the same wallet and reports settled
credits. The paid Notes summary tool contributes its measured calls to the
parent receipt in every edition. Trusted cleanup starts without prepaid
admission or holds and settles the saved cost as debt when needed. Notes
verifies that policy in both direct and queued handoffs. The account allowance
example applies one fixed summary charge across provider fallback and checks
standing at queued execution. Account holds also block new per-note turns.
Already dispatched work retains its settlement. Other child-work scenarios
remain open.
[Credit wallet contract](contracts/README.md#spend-ai-credits)

Portable table files compile to the existing fields, store exact revisions,
and generate reviewed SQL. Root apps can register declared physical table
names while the catalogue checks unique ownership. Notes plans artifacts
offline and applies them through a dedicated migration owner in the normal
release command. A shared process test covers a fresh install, compatible
expansion while an earlier web role is serving, and immutable history.
The source and packaged gate also covers canonical file revisions, staged
retirement and adoption of a matching existing Notes schema.
[Table design and schema adoption evidence](../table-design-compatibility-v2/compatibility.json)
Cloud's branch editor uses the standalone Rust planner when configured
by the Cloud operator.
[Table design contract](contracts/README.md#design-tables-from-files)

Boolean and integer model fields share form coercion, SQL defaults and public
projection with the other editions. The MariaDB case reads their rows, including
stored nulls and integers outside a newly configured write bound.
[Flags and counts contract](contracts/README.md#store-flags-and-counts)

The numeric decimal builder shares MariaDB scale rounding, assignment bounds
and JSON numbers with TypeScript and Go. The portable table compiler uses it
for Notes review measurements. The exact decimal builder owns decimal text
and its own precision and scale checks.
[Decimal contract](contracts/README.md#store-decimal-values)

The numeric primary key fixture checks MariaDB's generated schema and reuses
the allocated key for updates and links. Tests also exercise rollback and
keys above the signed 64-bit range.
[Generated key contract](contracts/README.md#generate-numeric-primary-keys)

The shared reviewer fixture proves logical-key assignment, explicit target
loads, generated foreign-key actions and Cloud link metadata. Link fields
publish presence rules and convert the key through the target field.
[Relationship contract](contracts/README.md#link-related-records)

Choice fields preserve declared tokens, casing and defaults on the shared
MariaDB review records. The same builder controls request rules, SQL queries
and ordered choice metadata in Cloud.
[Choice contract](contracts/README.md#declare-choice-fields)

Textual UUID fields support optional generation before insert and preserve
stored values for legacy lookups. The MariaDB fixture checks linked workspace
and run records through all three editions.
[UUID contract](contracts/README.md#store-uuid-text)

Both JSON builders hydrate decoded defaults from SQL NULL, including a
string-valued default. The shared Notes fixture uses native JSON, TEXT and
LONGTEXT columns and exercises quoted strings, legacy rows and large reports.
Authored documents and decoded model values retain key order for equality and
membership queries. Durable request fingerprints and stored flow declarations
explicitly sort the JSON components that use lexical order.
[JSON contract](contracts/README.md#store-structured-json)

String lists normalize review tags from decoded arrays, JSON text and delimited
text. Request validation checks the raw array, and strict write limits still
allow queries for older lists. The shared MariaDB fixture checks normalization,
physical JSON storage and lookups across all three editions.
[String list contract](contracts/README.md#normalize-string-lists)

URL fields use browser normalization on assignment and in predicates.
They retain imported text during hydration and apply literal or factory
defaults when SQL returns NULL. The Notes link fixture verifies request
validation, normalization, storage and reciprocal MariaDB reads.
[URL contract](contracts/README.md#store-review-urls)

String fields support independent VARCHAR and model lengths. Long text has an
optional model length bound. Both preserve loaded text and literal defaults,
apply request validation before coercion, and support lookups after a write
limit has tightened.
[Text contract](contracts/README.md#store-titles-and-long-text)

Email fields share VARCHAR storage, including literal SQL defaults. They
preserve imported addresses and apply configurable trimming and lowercasing
to assignments and query inputs. The field adds the standard raw email rule
after the string and length rules.
[Email contract](contracts/README.md#store-review-contact-emails)

ULID fields preserve the stored key when updating imported rows. New values
use the same trimming, casing and format rules as the TypeScript field.
Database-owned ULIDs use the insert's returned row on MariaDB.
[ULID contract](contracts/README.md#generate-ulid-model-keys)

Timestamp fields parse and expose UTC milliseconds. Reads of older DATETIME
columns retain their stored milliseconds, and literal defaults pass through
the same conversion. Automatic values are staged until a successful write.
[Timestamp contract](contracts/README.md#store-utc-timestamps)

Existing records validate fields they loaded or assigned. A projected-out
required field can stay unloaded while a patch validates each explicit
assignment. Both paths report failures through `DbError::Fields`.
[Update validation contract](contracts/README.md#validate-record-updates)

A bound password verifies the saved credential. Blank input cancels a staged
change, including after a failed SQL write. A save from an older loaded record
leaves a newer credential intact when the password input is blank.
[Private password contract](contracts/README.md#store-private-password-fields)

Staged retirement preserves the earlier model's storage until a later
cleanup release. The shared Notes case verifies that cleanup waits for the
retirement migration and that the retirement release can serve during cleanup.
[Shared retirement contract](contracts/README.md#retire-storage-across-releases)

The Notes migration publishes model-owned field settings to `db3_tables`.
The shared Cloud fixture reads physical column labels and finds a linked
note by title. Reapplying the migration refreshes the model metadata and
keeps settings for the portal's own tables.
[Field settings contract](contracts/README.md#describe-tables-in-cloud)

The Notes console inspects named local disks, lists retained artifacts and
publishes staged files by move. It finds the committed file after opening
a new console. Local disks resolve a path for trusted host callers.
[Local disk contract](contracts/README.md#inspect-and-publish-local-files)

Shallow and recursive listings match the shared local and S3 entry metadata
cases, including omitted sizes, zero-byte S3 files and optional timestamps.
The Notes console exercises both configured providers from the staged crate.
[Listing contract](contracts/README.md#list-stored-files)

Source Rust and the generated Notes project passed the managed spreadsheet
case with XLSX enabled. The smaller source profile also passed CSV and TSV
page reads and returned the workbook-disabled result for XLSX.
[Spreadsheet contract](contracts/README.md#read-spreadsheet-pages) ·
[Managed read evidence](../spreadsheet-pages-compatibility-v3/data.json)

Notes calls the app-owned backup handler on the active database. The source
and package gate restores the original and edited note from private MariaDB
dumps. A published manifest with missing or checksum-mismatched SQL produces
a terminal integrity failure. Replay verifies the archive once the matching
bytes are restored.
[Database backup contract](contracts/README.md#back-up-an-application-database) ·
[Backup evidence](../data-notes-backup-compatibility-v1.json)

Field-aware query patches in the Notes console honor the owner, expected
value and explicit row limit, including zero. The record lifecycle checks
rollback of an update to a trashed row.
[Bulk update contract](contracts/README.md#patch-matching-records)

The Notes list verifies date bounds in UTC, creation-time order with
ID ties and owner-scoped totals before paging.
[Record paging contract](contracts/README.md#page-and-filter-records)

The Notes session settings share the TypeScript and Go fixture for device
descriptions, current-session identification and account-scoped revocation.
The browser can sign out another device or the entire account. The test
checks rejection of the ended cookies after replacing the web process.
[Device session contract](contracts/README.md#manage-signed-in-devices)

Version 2 source compilation, inline execution and durable branch processing
share Notes acceptance cases with TypeScript and Go. The version 1 engine
serves older flows. Native replay uses original or latest source with
explicit lineage. Native v2 child runs cover waited outputs, failure recovery
and detached start through the shared Notes scenarios. Version 2 webhooks
and hosted forms verify the shared HTTP contracts and run in the Notes demo.
Schedule triggers share calendar and delayed queue behaviour with TypeScript
and Go. The Notes launcher shares its definition directory across web,
worker and scheduler commands. The fixture serves both forms and completes
each admitted parent and its awaited child in separate MariaDB workers.
The console retains successful and failed starts after catalogue withdrawal
and queue cleanup. The schema upgrade copies older completed and queued
receipts. A failed delivery replay keeps its lineage and is rejected on the
first attempt. A fresh `scheduler:run` admits a new occurrence. Workers from
the preceding receipt-aware preview and the current build complete each
other's manual starts and read the same retained history.
[Notes workflow catalogue](contracts/README.md#notes-scheduled-workflow)

The Notes Triage workflow uses a fresh conversation scoped to the workflow
run. Its strict reply schema stays in effect through tool calls and final
validation. Each leased attempt can record its conversation and known
provider cost. The step's error edge handles exhausted retries.
[Workflow agent contract](contracts/README.md#run-an-agent-in-a-workflow)

The MariaDB queue keeps the next claim available for staggered slots. The
Notes worker handoff holds two deliveries during shutdown and completes new
work in a replacement pool. Retention preserves recent attempts and waiting
runs alongside the saved schedule receipt.
[Notes worker handoff and retention](contracts/test-notes-job-run-retention.mjs)

The shared Notes assistant verifies owner and note scoping, retention of a
failed question, and follow-up history across a host restart. It exercises
the existing direct agent store with a simulated provider.
Dock starts the Rust Notes web and worker from the local profile. It streams
and resumes turns through the native executable, then reads the saved messages
and latest provider prompt through that same executable with the roles stopped.
The queued Notes case checks durable receipts, ordered provider context and
the app's reconstructed worker with the same shared fixture.
The same suite exercises stop during a provider request, cancellation of
waiting follow-ups, and a new turn in the stopped conversation.
Notes saves the same turn attention and `notify_user` notice as TypeScript.
It uses the existing unread inbox and notification worker to tell the owner.
[Conversation attention contract](contracts/README.md#notify-the-user-about-a-conversation)
The shared steering case checks guidance after tool output and queues late
guidance behind the completed answer. The native retry case restores received
guidance alongside saved tool output.
The shared queue cases check the pinned TypeScript retry budget after a final
lease expires. Native final-expiry settlement remains an explicit dispatch
policy. In that mode a replacement preserves accepted steering and FIFO
order across a failed transaction and an unconfirmed acknowledgement. Native
cases fence late output and retain or settle finalized provider output.
With a configured provider account scope, the Notes HTTP adapter also learns
request and token capacity from provider headers. A separate worker defers the
turn without spending an attempt and continues after the persisted reset.
Notes verifies OpenAI image fallback exhaustion with partial provider headers
and the per-request quota snapshot on successful and failed calls.
[Shared provider capacity contract](contracts/README.md#coordinate-provider-capacity)
Notes selects providers in the same named order as the TypeScript starter.
Its direct generation and separate queue worker preserve each provider's
configured model and keep tool follow-ups on the account already selected.
[Shared provider failover contract](contracts/README.md#configure-ai-provider-failover)
The Notes worker checks for provider inactivity while waiting for response
headers or body data. The shared test verifies that an active stream can
exceed the inactivity limit and that a stall after an accepted event saves a
terminal failure with the same code across editions.
[Provider inactivity contract](contracts/README.md#set-a-provider-inactivity-limit)

The Notes security review binds a private attachment to one read-only tool.
The shared fixture checks the owner's saved conversation, its report hash,
the exact evidence on the provider wire and refusal of foreign attachments.
[Defensive security review contract](contracts/README.md#build-a-defensive-security-review-agent)
Apps can select registered providers and pin each attempt's model for a
direct request or agent. Notes verifies this with separate server-owned
summary and assistant selections, including a worker that loads the pinned
assistant model in another process.
[Shared provider selection contract](contracts/README.md#select-providers-for-a-call-or-agent)
The Notes assistant supports hosted web search on a Responses account. Its
queued reference run saves the terminal actions and URL citations and prices
the billed searches using the shared catalog. The known fees survive when the
model lacks a rate. A replacement worker can recover an interrupted note
read with the same provider connection and model and retain the saved fees.
[Hosted search contract](contracts/README.md#use-hosted-web-search)

The same Responses adapter supports hosted file search with configured vector
stores. Notes saves the provider receipts and file citations through worker
recovery. The pricing catalogue includes the hosted file search call.
[Shared file search contract](contracts/README.md#search-a-reference-file-collection)

The workspace assistant uses the Responses image tool for private PNGs.
A replacement worker restores the exact version and local file result
under the original provider account.
[Shared workspace image contract](contracts/README.md#generate-an-image-in-a-workspace)

The HTTP provider can reserve an app-owned budget for the actual serialized
request. The shared fixture verifies response and stream settlement, including
failed provider usage and paid results retained after settlement failure.
Notes shares a durable per-note output allowance across web and worker
processes. Its console applies verified provider measurements to uncertain
or expired pending holds. The legacy recovery command also accepts confirmed
usage for an older pending hold with no deadline after the caller has stopped.
The process fixture checks the reclaimed allowance after restart and verifies
that a recovered turn cannot dispatch again.
[Shared provider budget contract](contracts/README.md#reserve-provider-budget)
Notes uses direct text and structured outputs with an owned audit transcript.
The shared test checks caller opt-out, exact provider input, schema validation
and reopens the same transcript after a web restart.
[Shared direct generation contract](contracts/README.md#track-direct-ai-conversations)
Notes verifies opt-in vector recovery for the original actor, source and model,
and stores generated PNGs in the normal private attachment library. Its image
request audit records usage and the media reference.
[Shared generation contract](contracts/README.md#generate-embeddings-and-illustrations)
The shared passage test checks exact token counts, UTF-16 ranges and provider
input, then recovers the selected vector after a launcher restart.
[Shared passage contract](contracts/README.md#prepare-embedding-passages)
The native vector field supports MariaDB and MySQL storage. Rust binds and
selects MySQL vectors as binary data through SQLx. The SQLx record path reloads
MySQL inserts by primary key inside the transaction that created them.
The shared fixture checks raw array rules, hidden and explicit selection,
nullable vectors and named MariaDB cosine indexes. Notes projects cosine
distances within the owner and model scope. PostgreSQL tests cover dialect
metadata and vector text.
[Storage contract](contracts/README.md#store-a-native-vector) ·
[Related-notes contract](contracts/README.md#find-related-notes)

Notes resolves stable file view links and immutable revisions against an
authorized workspace library. The managed media service atomically publishes
version metadata and retains retired file identities for cleanup. The shared
workspace agent test verifies the old link stays closed across a disk failure
and a worker can reuse the path before cleanup succeeds.
[Workspace file contract](contracts/README.md#write-and-open-a-versioned-workspace-file)

Workspace Notes can stage an upload across multiple requests and web process
replacements. Each request authorizes the workspace and actor before using
the stage. A completed upload retains its JSON response and uses a media
receipt committed with the version placement, so retrying publication can
recover the original item.

The same resumable route handler now supports application-owned file
streams. Workspace Notes admits a named disk and path, scopes the key to
the workspace, and publishes the entire stream through the configured
provider. The typed example also verifies limits selected by filename.

The queued workspace assistant uses the same file write, read, list and
delete contracts as TypeScript. It adds scoped file links to the prompt
and stores each revision's conversation and root run. A recovered write
returns the original committed revision after a later editor saves a draft.
[Queued workspace file contract](contracts/README.md#write-files-from-a-queued-workspace-agent)

Waiting delivery cancellation preserves the saved run in MariaDB. App
retirement commits the occurrence cleanup with the cancellation. Notes
can also retry the broker receipt after a rejected history update.
[Waiting delivery contract](contracts/README.md#cancel-a-waiting-delivery)

Notes lists terminal MariaDB or Redis failures from its queue console. The
shared fixture replays a listed ID and verifies the retained source.
[Failure inspection contract](contracts/README.md#inspect-failed-deliveries)

Cloud reads native MariaDB queue counts, claims, worker observations and failure
details from the same Notes fixture. The queue expansion records the database
time of each newly claimed attempt.
[Cloud verification](contracts/README.md#inspect-a-database-queue)

Notes recovers database-backed readiness and existing sessions after a TCP
reset. During shutdown the Rust runtime clears its durable marker using a live
connection once admitted work and resources have drained. It then drops the
old socket that held the process lock.
[Shared HTTP failure fixture](contracts/test-notes-http-errors.mjs)

Queued workspace agents can bind resources to one attempt, observe committed
steering and tool activity, and check the saved result before acknowledging it.
[Queued workspace contract](contracts/README.md#observe-a-queued-workspace-agent)

| Area | Work still required |
| --- | --- |
| Apps/release tooling | The local creator generates Notes from pinned Cargo artifacts and verifies it in a clean consumer. Notes discovers opted-in direct Cargo dependencies at build time. The shared package test installs, upgrades, removes and reinstalls an independent feature with its data and catalogue metadata intact. Notes serves linked browser manifests, viewer navigation and protected workspace assets, with browser coverage in Chrome. A single web process supports shared online app administration. Its catalogue and CLI describe compiled, installed and retained features. Public registry releases and coordinated fleet upgrades remain open. Offline maintenance requires stopped and drained hosts. [Package lifecycle](contracts/README.md#install-a-packaged-feature-app) · [Catalogue contract](contracts/README.md#inspect-the-app-catalogue) |
| Database | Notes applies generated migrations, inspects the MariaDB catalog and adopts a matching forward-only baseline. Shared tests verify expansion with an older writer and retirement across releases. The record and vector contracts also pass on MySQL 9.5.0. PostgreSQL cases cover dialect metadata and pgvector text. The monitored executor and transaction scopes emit slow and failed query events. Read-only projections reuse model codecs for joined rows. Automatic capture through raw SQLx handles, drift beyond the version-one catalog and complete Vue form generation remain open. [Engine contract](contracts/README.md#configure-a-database-connection) · [Model migrations](docs/EDITION.md#generate-migrations-from-models) · [Adoption](docs/EDITION.md#adopt-an-existing-schema) · [Query monitoring](docs/EDITION.md#monitor-database-queries) · [Projections](docs/EDITION.md#project-joined-rows) |
| Queue/scheduler | The Notes console runs one-shot selection or several named pools and drains on shutdown with MariaDB and Redis. Both backends support per-pool intervals, per-slot batch limits, staggered startup and console names. MariaDB workers receive push wakeups through the authenticated Notes relay and can use stored deadlines with their idle recheck disabled. MariaDB observations show each pool's identity, selection and exclusions, active slots, terminal outcomes and liveness. The console dispatches registered jobs and replays MariaDB and Redis failures with durable lineage. Both transports honor persisted backoff and ordinary retry deadlines. The shared MariaDB tests cover deferral and fresh replay windows. The Redis replay contract verifies that other editions can process the replacement, retain a receipt and scope its live delivery. MariaDB and Redis workers verify recorded runs with fenced checkpoints, attempts, cancellation, retry and recovery. Redis terminal redeliveries acknowledge the saved outcome. Notes chains hold the summary until a count check succeeds, including after replay over MariaDB or Redis. SQL commits completion and promotion together and maintenance checks pending chain versions. Independent batches preserve their acknowledged prefix on failure. Installed job factories also apply to scheduled occurrences. Named and direct dispatches retain workspace summary progress on either transport. The console also prunes run history. Offline installation preserves compatible jobs, and retirement removes waiting delayed jobs with the app transition. Notes runs the installed summary's list, run and history commands with a separate worker. |
| AI | Past conversation search, text paging, agent history tools and post-turn summaries use saved conversation families. Agent Skills support file selection, workspace discovery and recoverable cache installation. Coding agents save native edit, command, plan and image receipts. The active Responses turn can view workspace previews with `image-processing` enabled. |
| Described routes | Notes verifies route schemas, typed query transformation, body validation, scoped MCP and in-process agent calls, and private exchange logging. Streamed downloads resolve the latest or pinned revision in the authorized library and return version history with writer attribution. Scoped uploads validate the byte stream before publishing a new item and allocate independent paths for same-name files. Raster uploads use `image-processing`. |
| Browser agents | Native Responses computer actions use an application-owned browser and preserve call IDs through screenshots. The local Notes check scopes navigation and stops before provider-requested review. Broader browser and provider tool coverage remains open. |
| Auth | Field-composed identity models support application fields and creation behavior on the configured account table. Host declarations configure password policy, optional Google and named external drivers. The host can delegate password sign-in to an application-owned driver while Auth issues the account's session. Sessions support fixed, relative and absent expiry. Recovery proofs support fixed deadlines and relative lifetimes in both issuance transactions. Auth migration preserves existing session and proof deadlines in UTC. Ordinary bearer verification is shared within a request and refreshes after local revocation. Arbitrary persistence adapters and remaining compatibility wrappers are open. |
| Media | Notes verifies private WebP previews and reconstructed PNG, JPEG, GIF, WebP and AVIF uploads. Reconstructed images use numbered placements and retain their recorded disk and write visibility. Anonymous delivery checks the exact note adoption and recorded storage visibility. A refused placement discards staged bytes. Animated WebP retains its frames and timing. |
| HTTP/SSR/network | Buffered and named streaming routes preserve request scope. Notes validates workspace JSON before write handlers and streams file downloads. The HTTP boundary links storage and database failures to private support records. Readiness and live session reads recover after a MariaDB interruption. Notes verifies browser JSON navigation and production asset links from rendered modules. The Vite launcher serves live client modules and the current Vue server entry with native request authorization. Embedded rendering supports prebundled browser-compatible Vue. The Notes proxy command verifies guarded HTTP and HTTPS through Chromium. Notes saves rendered PNGs as private attachments through the shared worker. Broader browser workflows remain open. |
| Development adapters | The Notes scripting console supports JavaScript with native model queries, saves and registered app methods. Broader exposure of TypeScript's app services, Pino plugins and grouped console presentation remain open. |
| Realtime/delivery | Durable push outbox replay remains to implement and verify. The pinned TypeScript service and the Rust implementation each keep channel memberships and presence process-local. |

Auth can bind app-owned tables for provider links, sessions, recovery proofs
and second factors. The source case and all 13 Auth cases in a fresh Notes
install passed against MariaDB. The new case preserves app columns through
reopening, revocation, password recovery, factor verification and account merge.
[Auth table contract](contracts/README.md#use-app-owned-auth-tables)

App-owned provider models run field conversions and record behavior during
credential writes and verified use. Executing the same model in all three
editions checks failed refresh, enrollment and credential writes as well as
concurrent ownership of a verified subject.
[Provider model contract](docs/EDITION.md#extend-the-provider-model)

An app-owned recovery model runs its fields and behavior when Auth issues a
proof. Direct issuance and caller-owned delivery transactions preserve the
configured deadline. Shared tests verify rollback, reopening and single-use
redemption with the app's saved fields.
[Recovery model contract](docs/EDITION.md#extend-the-recovery-model)

The combined Notes process passed the shared outage check with its HTTP,
queue and scheduler roles running. It reported 503 during the interruption,
resumed schedule reconciliation and completed the delayed job with one claim.
[Shared recovery check](contracts/README.md#recover-from-a-database-outage)

The earlier ActiveRecord benchmark is a historical narrow workload. It cannot
establish memory, throughput or hosting capacity for this expanded framework.
New comparisons must match services, provider behavior, database state,
concurrency and the complete process tree.
