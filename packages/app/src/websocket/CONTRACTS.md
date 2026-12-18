# WebSocket contract review

Reviewed TypeScript README, WebSocketEndpoint/Options/ServiceOptions/Channel/
Presence/Client contracts, WebSocketConnection and WebSocketChannels before
implementation. Existing Rust Socket/legacy echo transport remains compatible.

- Exact explicit HTTP(S) origins are mandatory, including public endpoints.
- Pending and active public connections count toward the total public limit and
  the transport peer's limit. An untrusted forwarded header has no effect on
  either limit.
  Required endpoints authenticate first `{type:"authenticate",token}` frame;
  cookie resolver replaces frame tokens. Public endpoints use `{type:"connect"}`
  and always have no user, even with session cookies. Success sends `ready`.
- Application payloads use `{type:"message",data}` in both directions. Binary,
  malformed JSON/envelopes and payload overflow disconnect before app actions.
- Each open/message action and server send gets fresh request/Auth state, live
  bearer revalidation and endpoint policy. Actions are sequential per socket;
  independent sockets run concurrently. Retained send handles recheck access.
- Socket count includes pending auth. Deadlines, inbound/outbound queues, frame
  bytes and pending access checks are bounded. Overload closes for reconciliation;
  no offline replay or delivery receipt is implied. Cancellation starts at close.
- Private channels match complete colon-separated segments, reject unknown or
  ambiguous definitions, cap128 subscriptions and reauthorize every delivery.
  Resource revocation removes membership and signals channel denial.
- Presence counts authenticated local connections by endpoint/user, removes on
  disconnect and exposes explicit cleanup-owned listeners only.
- Heartbeats detect stale/dead/revoked sessions; shutdown closes all connections
  within a bounded deadline and runs cleanup without authenticated request state.
- Trusted worker HTTP publication uses a dedicated constant-time checked secret,
  rejects browser Origin before JSON parsing, bounds64KiB requests, and never
  recursively relays. Worker client has bounded requests/no redirects/retries.
- Browser connection/reconnect/subscription ownership is a separate small JS
  adapter; Rust server does not invent durable event history or distributed
  presence. App routes/tenant checks remain explicit application policy.
