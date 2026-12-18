# Framework section interfaces

One host `App` owns shared framework services and process lifetime. Every feature
app, including every nested child, repeats the same contribution shape. The
TypeScript contracts were reviewed before each service implementation; detailed
inputs, outputs, errors and test ownership are beside that service in
`packages/app/src/{service}/CONTRACTS.md` or its README.

## Repeatable apps

```text
Host App                             shared services, pools and lifetime
└── AppDefinition: crm               workspace or external compiled crate
    ├── controllers / actions       /crm/contact/list
    ├── commands                    crm:import
    ├── jobs / schedules            crm.sync
    ├── models / migrations         crm.Contact → crm_contacts
    ├── client metadata             Vue entry, navigation and assets
    └── children: reports           the same AppDefinition contract
        ├── controllers / actions   /crm/reports/report/list
        ├── commands                crm:reports:export
        └── models                  crm.reports.Report → crm__reports_reports
```

Backend-only apps omit client contributions. Namespace/dependency validation is
performed before atomic mounting. HTTP actions require an explicit method,
controller/action and host authorization guard; compiled Rust methods are never
exposed by reflection. Namespaces identify ownership, not tenant authorization.

`App::app_service(owner, factory)` shares one concrete custom service per app path;
parent and child can reuse the same type with independent state. Framework services
remain shared at host scope. `App::provide(Arc<T>)` configures service instances
before resolution. Resource-owning provided framework services register cleanup
with the host. Default/provided cache resolution shares the same identity.

Code availability, SQL installation, process activation and client delivery are
separate states. External apps enter through Cargo and a rebuilt compatible host.
`AppManager::install` applies immutable reviewed assets under maintenance;
`start_runtime` checks installed code/schema and produces an `ActiveApps` snapshot.
`RuntimeSession` rejects new work and drains operation permits before shutdown.
Uninstall retains tables/history and refuses unfinished jobs/dependants. Explicit
rollback executes only an immutable authored reversal during quiescent maintenance.
Unclean process markers require inspected stopped-process recovery. Native hot
loading and coordinated online fleet upgrades are not implemented.

## Compact service map

| Section | Main interface | Ownership and observable result |
| --- | --- | --- |
| Host | `App`, `AppOptions`, `provide`, `service`, `app_service`, `on_close` | Shared identity, lazy initialization and cancellation-safe reverse cleanup. |
| Request context | `RequestContext`, `RequestValues`, `RequestLoadError` | Typed memoization and shared pending reads, with isolated seeds and retry after failure. |
| Apps | `AppDefinition`, `Apps`, `AppManager`, `RuntimeSession` | Recursive contributions, durable install/uninstall/rollback, admitted work and explicit recovery. |
| HTTP | `Router`, `Request`, `Response`, `StreamingRequest`, `StreamingResponse`, `request_cancellation` | Explicit routes, public errors, bounded streams and SSE. A request-owned cancellation signal follows setup and deferred response polling. |
| CLI | `CommandDefinition`, `CommandRegistry`, `Cli`, `ReplSession` | Typed options/aliases, discovery without startup, structured results, lazy preparation, cooperative workers and owned app cleanup. |
| Configuration | `Config`, `Env` | Immutable typed dot-path data and explicit live typed environment reads; missing, empty and null remain distinct. |
| Events | `Events` | Exact typed process-local events; listeners are awaited in order, once is removed atomically, first failure stops dispatch. |
| Health | `Health`, `Report` | Concurrent named checks with deadlines, ok/degraded/unhealthy state, safe public errors and no-store HTTP output. |
| Database | `Database`, `DbTransaction`, `TransactionScope`, `Model`, `ActiveRecord`, `Query` | MariaDB records, savepoints/row locks, bulk operations, soft deletion and batched current-record relations. |
| Fields | `FieldDefinition` → `BoundField`, concrete field types | Per-record conversion, validation, storage/query/output, defaults/dirty state and column ownership. ULIDs exist immediately on creation. |
| Migrations | `MigrationSet`, immutable plans, `SchemaSnapshot`, `AppManager` | Explicit risk policy, deterministic typed schema plans, durable pending/applied/reverse ledger, checksum drift refusal and inspected repair. |
| Validation | `Rules`, `Rule`, `validate`, `assert_valid`; model request policy | Returns original uncoerced input and safe aggregate failures. Field metadata generates allowed request rules without exposing secrets. |
| Serialization | `Serializer`, `SerializationRegistry`, `RuntimeValue` | Allowlisted versioned constructor-state envelopes and clean persisted model references reloaded with identity caching. |
| Security | `Security`, `ScryptPasswordHash` | Compatible authenticated encryption/password hashing; bounded native work, no implicit ephemeral key. |
| Authentication | `Auth`, `AuthProvider`, `Identity`, `TokenOptions` | Proof verification, account/provider ownership, digest-only revocable sessions, reset/suspension and isolated actor scopes. |
| Logging | `Log`, `LogTransport`, file/email/devtools destinations | Bounded redacted records, immutable bindings/dynamic levels, isolated failures, ordered flush and shared close. |
| Devtools | `HttpEventDispatcher` | Explicitly enabled bounded batched best-effort events, backoff, failure counters and owned deadline-bounded shutdown. |
| Queue | `Queue`, `DispatchRequest`, `JobDefinition`, `Worker` | Durable acceptance is distinct from completion; fenced renewable claims, retry/defer/fail, bounded async slots and separate blocking lane. |
| Scheduler | `Scheduler`, `ScheduleDefinition`, `ScheduleBinding`, `DailySchedule` | Persistent UTC intervals and IANA daily/DST occurrences, bounded catch-up, precise wakeups, replica dedupe and queue-receipt reconciliation. |
| Cache | `Cache`, `CacheDriver`, `MemoryDriver`, `RedisDriver` | JSON/null/TTL, local coalescing and refresh, invalidation fencing, bounded LRU or Valkey persistence and exact namespace clearing. |
| Storage | `Storage`, `StorageDisk`, `LocalDisk`, `MemoryDisk`, `S3Disk` | Named disks, bounded streaming, metadata/list/copy/delete, rooted local paths and signed multipart S3. URLs do not authorize private access. |
| Media | `Media`, libraries/files/placements, `ImageProcessor` | Caller-authorized scoped durable files, upload repair ledger, private delivery and bounded versioned variants. |
| Mail | `Mail`, `MailMessage`, `MailTransport` | Validated sender/recipient/content and one explicit transport submission. Acceptance does not prove inbox arrival. |
| Notifications | `Notification`, `Notifications`, `Recipient` | Complete recipient/channel rendering before delivery, stable retry keys and explicit partial outcomes. |
| In-app inbox | `InApp`, `InboxQuery`, scoped transitions | Durable recipient/scope ownership, content-checked dedupe, independent read/dismiss/archive and after-commit invalidations. |
| Network | `GuardedClient`, destination policy | Connect-time DNS checks, guarded redirects, credential stripping, bounded decoded body and total deadline. |
| URLs | `UrlGenerator`, app paths | Canonical origin/subpath links independent of request Host; generation is not redirect authorization. |
| WebSockets | `WebSockets`, `WebSocketEndpoint`, `ChannelDefinition`, `RemotePublisher` | Origin/auth preflight, fresh authorized actions/sends, bounded channels/local presence/heartbeat and worker publish HTTP. Native client reconnects and reloads authority. |
| SSR | `Renderer`, `RenderRequest`, `DocumentTemplate`; `VueRenderer` adapter | Authorized public data, paired build IDs, trusted Vue HTML and escaped inert hydration state; isolated bounded JavaScript runtimes. |
| AI | `Ai`, `Provider`, `Agent`, `Tool`, `AiStore`, `QueuedAgents` | HTTP, streaming, structured output, embeddings and images. Bounded tools, FIFO runs, provider compaction, durable conversation state, usage, budgets and SQL rate capacity. |
| Flows | `FlowDefinitionStore`, `BlockRegistry`, compiler, `Flows` | Versioned single-path graphs, nested snapshots, durable block boundaries/events, replay and queue-lease-fenced execution. |

All unit/integration targets live in the owning section's `tests/` directory;
shared disposable-database support lives in `testing/`. Provider tests simulate
only external services. Real MariaDB and Valkey targets fail explicitly when
required local configuration is missing.

## Web and distributed jobs share one app

A job is named, versioned app data, never serialized executable Rust code. API and
remote workers load compatible definitions and share the configured queue/database
and required resources. The worker continuously refills free concurrency slots;
slow I/O does not stall a whole batch or retain one database connection per job.
Effects remain at least once and need domain/provider idempotency. Native/CPU work
has a bounded lane separate from the async executor.

MariaDB is the implemented durable queue backend. Redis/Valkey currently implements
cache storage; a future queue/push-wakeup adapter needs the same durable receipt,
lease, fencing, retry and recovery semantics. Subscriptions alone cannot establish
job durability.

## Vue SSR and hydration share source

The demo's `client/app.js` is the rendering tree for both server and browser.
Rust authorizes/loads data, passes it to `VueRenderer`, assembles trusted HTML and
embeds that same JSON for hydration. QuickJS creates fresh globals per request,
without filesystem/network/backend bindings. Native rendering has bounded slots,
admission, memory, execution and input/output limits. Cancelling a caller does not
free a still-running native slot. The browser checks the paired build identity.

This removes duplicate templates and avoids a Node process per render. It is an
implemented adapter for prebundled browser-compatible Vue code, not a claim of
Vite HMR, Node/native-module compatibility, streaming SSR or measured superiority.
Public prerender/cache pipelines remain work. Default personalized responses are
private/no-store; public caching requires explicit variation and invalidation.

## Scope and next handoffs

See [PORTING.md](../PORTING.md) for the remaining feature inventory, including
AI context measurements, browser reconciliation, live schema automation, additional queue
backends/calendar schedules, native media codecs and release/client tooling.
See [the demo](../apps/demo/README.md) for the composed starter use case and
[verification](SERVICE-VERIFICATION.md) for the current evidence.

Before another handoff, review the actual TypeScript implementation/tests, record
inputs/outputs, ownership, failures, side effects and dependencies beside the
service, then implement and verify one complete path. Update the remaining-work
inventory after tests pass. The earlier partial read benchmark cannot establish
full application capacity.
