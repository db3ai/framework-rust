# Guarded outbound network

For an owned Chromium context, `db3_http_axum::browser_proxy::BrowserProxy`
owns the authentication, HTTP streams and HTTPS tunnels. It uses this
module's checked address connector.
[Browser transport contract](../../../../contracts/README.md#guard-browser-traffic)

`GuardedClient` fetches application-selected HTTP(S) requests whose destination
may be untrusted. URL literals, reserved hostnames and every redirect are checked.
The reqwest connector uses the same checked DNS answers that determine the actual
socket destination, preventing a separate preflight/connection DNS rebinding gap.
Environment proxies and automatic redirects are disabled. TLS verification stays
enabled when trusted local configuration sets `allow_private`.

The policy covers reserved/private IPv4 and IPv6, mapped IPv4, NAT64 and6to4 forms.
Redirects rewrite POST for301/302 and non-GET/HEAD for303, discard body headers
when rewriting and remove authorization/cookie/proxy credentials across origins.
The default is four hops,30 seconds including body consumption and8 MiB decoded
response bytes. A manual redirect option returns the first hop unchanged.

Responses are fully consumed within the byte budget and returned with status,
headers, bytes and final URL. Compressed responses are decoded by reqwest before
the byte guard retains them. The application can parse text/JSON afterward.

`fetch_stream` applies the same policy and returns header metadata before consuming
the final body. `GuardedStreamResponse::limit` only tightens the original decoded
byte allowance; it never resets bytes already read. Consumers may use `chunk`,
`read_all`, or `copy_to` to an `AsyncWrite` destination. The original deadline
includes redirects, pauses after receiving headers and destination writes. Body
limit/timeout failures and dropping the response close its owned body stream.
`fetch_headers` keeps its intentional empty-body behavior, including large targets.

`fetch_prefix` reads only an explicitly bounded decoded prefix using the same
connect-time DNS, redirects and original total deadline. A larger advertised
Content-Length does not reject a useful bounded preview. Reaching the prefix
budget drops the remainder of that owned stream; compressed bodies still count
decoded bytes. This differs deliberately from `fetch`, which requires the complete
body to fit, and never weakens the client's configured maximum prefix allowance.

Set `GuardedClient::with_origin` from trusted application configuration to
confine the first request and every followed redirect to that exact origin.
The Notes import uses this boundary when given a local source.

Tests in `network/tests/` exercise owned loopback sockets, redirect semantics,
body budgets and resolver refusal. The shared Notes browser case exercises the
`db3-http-axum` adapter with HTTP and HTTPS traffic. `CONTRACTS.md` records the
TypeScript review.

## Inspect reverse proxy routes

`parse_nginx_routes` reads upstream hosts and server locations from a
configuration snapshot. `upstream_role` reads the release suffix of an
upstream name. The helpers take configuration text and return route data.
[Shared proxy route contract](../../../../contracts/README.md#inspect-reverse-proxy-routes)
