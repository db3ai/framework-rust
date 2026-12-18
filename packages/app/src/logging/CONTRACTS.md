# Reviewed TypeScript contract

Reviewed TypeScript `Log.ts`, logger/transport/options contracts, `EmailLogTransport`, `DevtoolsLogTransport`, `registerHttpExchangeMonitor`, `httpBodyCapture`, `redactLogEmail`, the README and tests.

`Log::write` admits bounded, already-redacted JSON records to an owned asynchronous worker. Existing children share dynamic severity changes; immutable child bindings and nested task-local request context merge before redaction. Common credential field names are matched across case/separator variants, and application-defined dotted wildcard paths are supported. Destinations receive complete JSON lines. Each destination has bounded write/flush/close waits; one failure does not prevent siblings being attempted. Admission drops and destination failures are observable counters.

`flush` is an ordered delivery barrier. `close` closes admission, drains within a deadline, cancels a stuck worker and invokes every destination's close once. Concurrent shutdown callers share an owned operation, so cancellation of the first waiter does not strand resources. `FileTransport` appends JSON lines and explicitly releases its file on close. Custom destinations implement `LogTransport`.

`App::configure_logging` selects console, file and Devtools destinations from
explicit options and the shared `PLATFORM_LOG_*` settings. It emits db3's flat JSON
envelope. Devtools delivery is best effort for this configured logger.
`Log::new` uses the native record shape for explicit transports.

`EmailLogTransport` resolves the existing `Mail` service lazily and sends only admitted error/fatal records. Pending and per-minute limits bound operator email; failures stay contained and use safe stderr diagnostics. Email applies an independent credential-shaped string/URL redaction layer. A delivery-origin marker survives the logger queue so logs produced by the mail provider cannot recursively email themselves. The mail transport owns bounded delivery, flush and shutdown operations.

`DevtoolsLogTransport` normalizes Rust and compatible Pino records into shared log events, then uses the framework's bounded `HttpEventDispatcher` for delivery. It owns only its explicitly supplied dispatcher.

`HttpExchangeMonitor` captures bounded development exchanges in the Axum adapter.
Host route exclusions apply before capture. Request-only previews can be enabled
outside development. Headers, query parameters, JSON and forms are redacted.
Streaming and binary payloads use omission metadata. Request scopes correlate
arrival, completion, errors and captured exchanges.

Described actions can set `RouteInput::with_secret_input(true)`. The router
selects the policy from the matched route and the monitor records a hidden
body marker with the normal request correlation.

Native terminal output uses Rust's console formatter. Pino serializers and plugins
remain specific to the TypeScript logging driver.
