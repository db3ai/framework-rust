# Mail

`Mail::new(from, transport)` resolves sender defaults and recipient lists, validates
content/retry identity, and invokes exactly one provider submission. `Mail::file`
uses local JSON previews. Production providers are explicit `ResendTransport` or
`MailgunTransport` instances with credentials supplied by application configuration.
No live provider is enabled automatically.

File previews honor explicit retry keys. Each attempt writes and syncs a private
temporary file, then publishes a complete receipt through an atomic link under
the key's digest. Concurrent retries and restarts return that original receipt;
reusing a key with different normalized content is refused. Accepted receipts do
not expose the key. Unkeyed messages remain independent deliveries. This local
guarantee does not add remote idempotency support to Mailgun.

## Send transactional mail

Resend forwards an application retry key through `Idempotency-Key` and preserves
message headers. Mailgun submits the sender, recipients, subject and body fields.
Both use a 15-second deadline, refuse redirects, and bound response bodies.
Provider errors retain the status and any validated code and retry time.
A receipt describes API acceptance. Provider events establish mailbox delivery.

Unlike the reference's permissive address formatter, Rust rejects CR/LF/NUL header
injection before provider submission. Providers never retry automatically. Durable
jobs, templates, recipient authorization and retries are application-owned.
Tests in `mail/tests/` exercise asynchronous preview files and a loopback Resend
endpoint. The Notes fixture runs the normal direct and worker entry points with
simulated Resend and Mailgun.
[Shared mail contract](../../../../contracts/README.md#send-transactional-mail)

Call `Mail::from_env` with the application's `Env` reader and an optional
fallback sender, or use `transport_from_env` to select only the transport.
An empty or unknown selection uses local previews.
[Environment settings](../../../../contracts/README.md#configure-a-mail-transport)
