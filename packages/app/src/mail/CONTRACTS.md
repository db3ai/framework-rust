# Mail contract review

Reviewed TypeScript Mail, FileMailTransport, ResendTransport, MailgunTransport,
MailDeliveryError and mail/idempotency tests before implementation.

Normalize recipients to a list, resolve the default sender, require recipients
and text/HTML, and validate printable ASCII idempotency keys (1–256). A send calls
one selected transport exactly once; acceptance is not inbox delivery. File writes
local JSON previews; Resend preserves headers and forwards Idempotency-Key as HTTP
metadata; Mailgun posts form fields and ignores application idempotency/header
metadata as in the reference. HTTP transports forbid redirects and bound time.
Provider refusal preserves safe provider/status/code/retry time. Applications own
content templates, recipient authorization, durable jobs and retry policy.

The environment factory accepts an explicit `Env` source and reads a single
transport configuration. `MAIL_TRANSPORT` takes precedence over
`MAIL_MAILER`. Missing provider credentials fail construction. Missing or
unrecognized selections open local previews when the application sends.
New preview directories and files use owner-only permissions on Unix.
