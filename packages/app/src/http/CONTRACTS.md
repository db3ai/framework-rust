# HTTP delivery contract review

TypeScript reference: server controllers, WebSocket upgrade contracts and SSR
adapters. Business actions retain framework-owned request/response types;
adapter crates own HTTP bodies, upgrades, status/header encoding and serving.
A route registry must reject collisions atomically and create fresh action
context. Public client errors are explicit; internal errors stay private.

Buffered and streaming routes accept absolute paths with named `:parameter`
segments and a terminal `*remainder`. A remainder captures decoded segments
after its prefix, including the empty suffix of an explicit trailing slash.
Exact paths take precedence, then literals, named parameters and remainders.
Each capture is decoded once. Duplicate shapes for a method fail registration
even when parameter names differ.
Read the captured values with `path_parameters(&app)` inside the handler.
Put value validation and record authorization at the application boundary.

Install `Router::set_request_admission` to inspect the HTTP head before the
adapter collects buffered input or hands a stream to its owner. The policy
receives the matched registration template, so it can distinguish registered
machine endpoints from similarly named paths. Keep signed payloads `Raw` and
use `Json` to validate buffered JSON before dispatch. The error boundary
selects the protected response format when enabled.

Buffered routes retain their existing contract. Explicit streaming routes expose
owned chunk streams for uploads, downloads and SSE. Adapters select these before
collecting a request body, enforce cumulative input limits, and pull response
chunks under transport backpressure. SSE producers use bounded channels and
observe disconnect. Deferred response polling restores its original typed
request context without sharing it with another response. A failed response
stream terminates delivery; it cannot rewrite headers already sent.

## Browser JSON navigation

`Router::enable_browser_json_formatting` and `set_http_error_boundary` enable
representation negotiation for buffered GET responses with `application/json`.
A navigation gets two-space indentation after the boundary settles the status
and body. Size and depth bounds preserve the compact representation for costly
reformatting. The formatter copies the existing number and string tokens.
Streams, downloads, encoded bodies and integrity-protected responses retain
their bytes. Eligible GETs vary by `Sec-Fetch-Mode`.

## HTTP failures

Install `HttpErrorBoundary::new(environment)` on the application router to
normalize server errors in buffered, fallback and streaming actions. The
boundary responds to 5xx failures with a support ULID and generic copy in
protected environments. It joins the ULID to the original application error
or bounded explicit error body in the private log. A configured observer can
retain the same record in application support tooling.

Use `record_http_error(&app, error)` inside the action to keep the original
typed source with the current request. The boundary treats captured internal
errors as server failures even if an application mapper supplies a successful
or client-error response. An explicit client error supplies its safe message.
Oversized buffered input uses `request_failed`. Empty or malformed buffered
JSON on a route that selected `Json` uses `bad_request`.

The streaming path drops protected 5xx bodies and checks a readily available
first chunk for a failure before it returns the response to the adapter.
Pending successful streams proceed immediately. The HTTP transport terminates
delivery on later failures.
