# Authorized WebSocket endpoints

`WebSockets::new(auth, options)` mounts controller-style JSON endpoints through the
existing HTTP router. `WebSocketEndpoint` defaults to authenticated access; public
endpoints explicitly call `.public()`. Allowed origins are mandatory. Set
`SocketLimits::max_public_connections` and `max_public_connections_per_source`
to limit pending and active public connections. By default, one quarter of
total capacity is public, with at most 16 public connections per transport IP.
The Axum
adapter preserves original query/header/cookie metadata and runs origin preflight
before accepting the upgrade. Legacy `Router::websocket` handlers remain supported.

The first frame is `{ "type":"authenticate", "token":"..." }`. On session
endpoints a configured cookie resolver replaces the submitted token. Public
endpoints receive `{ "type":"connect" }` and use anonymous identity. The server sends
`ready`, then both directions use `{ "type":"message", "data":... }`. Binary,
malformed or oversized frames close before controller work. Tokens never belong
in URLs or subprotocols.

Each action, retained server send and heartbeat gets fresh RequestContext/Auth
state, current identity validation and endpoint authorization. Actions are
sequential per socket while the wire reader and other connections remain async.
Queues, frame bytes, buffered output, concurrent pending sends, auth deadlines,
heartbeats and shutdown are bounded. `SocketContext::signal` enables cooperative
work cancellation; callback cleanup runs without retained authenticated identity.

## Machine and service clients

Use `WebSocketEndpoint::token(authenticate)` for a service with its own bearer
credential. Return `Ok(Some(WebSocketPrincipal::new(id)))` after resolving the
token, or `Ok(None)` for an invalid or revoked grant. Attach fresh application
claims using `with_claims` and read them in an action with `claims::<T>()`.
`SocketContext::principal` exposes the service identity. `ClosedContext::principal_id`
identifies the machine during cleanup. Session fields are empty for service clients.

Services may omit Origin. A supplied Origin must match exactly. The endpoint
rechecks credentials, stable principal ID and policy on actions, sends and
heartbeats. Use session endpoints for browser channel subscriptions.
[Notes machine implementation](../../../../apps/demo/src/note_machine.rs)

## Channels and worker publication

`ChannelDefinition` matches whole colon segments and requires a pure resource
policy. Browser subscriptions are private, capped at 128 per connection, and checked
again on every publication. Lost resource access removes the subscription and
sends a denial. Trusted controller memberships are separate cleanup-owned handles.
`presence(path)` counts local authenticated tabs/devices and requires app-owned
permission before exposure. Dropping `PresenceListener` or `ChannelMembership`
cleans only its owner's listener/membership.

`publish` is process-local on mounted APIs. Explicit worker `RemotePublisher`
configuration sends one bounded authenticated HTTP request without redirects or
automatic retry. `register_publish_receiver` rejects browser Origin and invalid
service secrets with `401` before reading the body, validates a 64 KiB envelope
and returns an empty `204` after local publication. Earlier receivers returned a
recipient count. This is best effort. Clients reload authoritative state after
subscription/reconnect. No durable replay, outbox, distributed presence or
multi-replica fan-out is implied.

`BROWSER_CLIENT_SOURCE` embeds the standalone module from the TypeScript
framework. Serve it as JavaScript and import `WebSocketClient` in the browser.
Notes serves `/notes/websocket-client.mjs`. The module is SSR-safe and restores
subscriptions one at a time after reconnect. Dispose user-owned listeners
on logout and reload the authorized snapshot in `onSubscribed`.
[Shared browser client contract](../../../../contracts/README.md#connect-a-browser-client)

Tests in `websocket/tests/` use actual local protocol sockets, MariaDB auth and
resource policy changes. Adapter tests live separately in `http-axum/src/tests/`.
Browser client contracts run with `node --test websocket/tests/client.test.mjs`;
its only simulated component is the external native transport interface. The
composed demo provides the real browser integration path.
