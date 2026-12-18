# In-app inbox contract review

Reviewed TypeScript InApp, public contracts, validation, InAppRecord and tests
before implementation.

Accept up to100 distinct existing recipients atomically in stable lock order;
validate message/action/scope/type/retry-key. Dedupe by recipient+scope+type+key,
reject changed content for an existing key, and return created/existing IDs in
first-input order. Recipient scopes are explicit; non-account scopes fail closed
without policy. Readers require isolated authenticated identity, and scope policy
runs for receive/read/update. Inbox pages exclude archived rows, banner view also
excludes dismissed/non-banners, and unread count spans the unarchived scope.
Read/unread/dismiss/archive are independent and recipient-owned; foreign IDs use
the same not-found response as missing IDs. Hooks run after committed mutations,
never deduplicated sends or reads; hook failure cannot undo acceptance. Rich HTML
is trusted app content and must be sanitized by the consuming renderer.

Rust exposes a transaction-bound acceptance helper with explicit after-commit
notifications, since the existing Rust database has no ambient transaction API.
