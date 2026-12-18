# Network TypeScript contract review

Reviewed `network/README.md`, `privateNetworkAddresses.ts`, `guardedFetch.ts`,
`readResponseBody.ts` and the service contracts before implementation.

A guarded fetch validates initial URLs and each redirect, and validates DNS
addresses used by the connector. Preflight-only DNS checks do not prevent
rebinding. HTTP(S) only, no URL credentials, loopback/private/reserved IPv4/IPv6
and embedded IPv4 forms refused by default. Application configuration may permit
private destinations; TLS verification remains enabled.

Redirects default to four hops, may be manual, rewrite POST to GET for301/302 and
non-GET/HEAD for303, clear body headers after rewriting and remove authorization,
cookie and proxy-authorization across origins. Deadline covers body consumption.
Decoded-byte limits are enforced incrementally before retaining each chunk.

The optional TypeScript Playwright guarded context uses a checked CONNECT proxy,
disables bypass/service workers/WebSockets and cleans owned sockets. A Rust HTTP
client implementation does not establish browser-proxy parity; that adapter
remains separately tracked until implemented and verified.
