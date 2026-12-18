# Authentication contract review

Reviewed TypeScript `Auth.ts`, provider contracts, Google/password drivers,
AuthToken, PasswordResetToken, PasswordLoginAttempt, README and session-revocation
and provider tests before implementation.

- Accounts and provider credentials are separate. Driver verification returns a
  normalized profile; service persistence owns account creation/linking/sessions.
- Never merge an external identity into an existing account by matching email.
  An authenticated owner explicitly links providers. Prevent last-provider removal.
- Password registration accepts only public identity fields. Password replacement,
  all reset-link invalidation, bearer revocation and recovery suspension clearing
  commit together, serialized by account and identity locks.
- Password failures for known and unknown identities share exact normalized
  digest keys and equivalent hashing work. The default cooldown is 15 minutes
  after 20 consecutive failures. Verified identity-matched recovery clears
  the state early. Only the threshold transition returns an opaque occurrence
  for trusted server use.
- Bearer/reset secrets are random and returned once; only SHA256 digests persist.
  Sessions reject expiry/revocation, expose safe metadata and support account-owned
  current/single/all revocation. Password-reset links expire and are single-use.
- Authenticated state belongs to isolated async scope; no cross-request global user.
- Google verifies RS256 signature, key ID, issuer/audience/expiry, optional domain
  and optional matching CSRF pair, with cached remote JWKs or explicit test keys.
- The optional passkey verifier follows TypeScript `auth/Passkeys.ts` from
  `af6876c1`. A recent account completes user-verified, discoverable enrollment.
  Sign-in verifies the relying party, origin, account handle and short-lived
  sealed challenge. The conditional assertion claim and session insert run in
  one transaction. Account merge keeps the authenticator's handle usable.
- HTTP transport, CSRF strategy, account route authorization and external tokens
  remain consuming-application policy.

Rust uses explicit typed account fields and service-owned MariaDB tables. A custom
identity repository/table mapping and ActiveRecord inheritance integration require
an explicit adapter rather than pretending dynamic Rust inheritance exists.
