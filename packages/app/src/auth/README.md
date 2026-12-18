# Authentication

`Auth` separates accounts from proof providers and revocable bearer sessions.
Construct it with the shared `Database`, `AuthOptions`, and `ScryptPasswordHash`.
Schema installation is explicit through `schema_statements()`/`install_schema()`;
apps should retain the initial SQL in reviewed migration assets.

Password registration accepts typed public name/email/password values only and
atomically creates the account, password provider and first bearer session. Email
identity comparison is exact after trim/lowercase normalization. Only SHA256
bearer/reset digests persist; returned issuance values deliberately omit Debug.
`tokens_for`, `revoke_token`, `revoke_current_token` and `revoke_all_tokens` expose
account-owned safe session projections.

`authenticate_password` serializes per-identity failure/suspension state, including
unknown identities, using a durable digest-key row lock. Unknown identities perform
real password verification work. The default cooldown is 15 minutes after
20 consecutive failures. Configure the threshold with `AuthOptions` and
call `with_password_suspension_duration` to change the cooldown. Its `None`
option requires verified password recovery to lift the suspension. Only the
threshold transition returns trusted opaque occurrence metadata. Password
recovery serializes account and reset state and
atomically changes the credential, consumes all recovery links and revokes every
session. Failed validation or SQL rolls back the entire replacement. Authenticated
password change revokes sessions/links but does not clear a suspended identity.

For durable private delivery, call `create_password_reset_token_in_transaction`
with your app's SQL transaction and the resolved identity. Seal the message in
that transaction before committing. Before submitting a stored message, call
`is_password_reset_token_usable` to check the same account and recovery address.

`AuthProvider` verifies proof only. `GoogleAuthProvider` validates actual RS256
signatures, every audience, any authorized party, issuer, expiry, and any
configured domain or CSRF pair. It caches bounded JWK responses using their
freshness headers. Provider profiles cannot auto-merge into an existing email account.
Owners explicitly link/unlink providers; removal cannot strand the final login
method. Auth saves the linked provider's name, email proof, avatar and selected
claims. Account reads use `Identity.email_verified_at` and `avatar_url`.
Install the additive Auth schema before routing requests with an updated build.
Provider summaries exclude secrets, provider subjects and raw profiles.

`issue_token_for_linked_provider` signs in an already linked subject and
applies its authenticator policy. The Google driver checks the signed nonce
when the host passes an `expectedNonce` in the proof JSON.

Pass the application's persistent encryption service to
`Auth::set_two_factor_security` and install the Auth schema. Enrollment uses
`start_two_factor` then `confirm_two_factor`. Password and provider sign-ins
return `AuthError::TwoFactorRequired` when the account needs a code. Use
`complete_two_factor` to consume the pending challenge and the authenticator
step or recovery digest with the new bearer session. Settings can read the
remaining code count, regenerate recovery codes and disable the factor.

`merge_users` supports host-confirmed account consolidation. A verified
provider already owned by a different account returns `AuthError::ProviderLinked`.
Use that result privately to request both sign-ins and their required factors.
Supply both recent bearers with `MergeSessions` for transactional revalidation.
Use `MoveAccountData` and its connection to transfer all app-owned records.
The destination retains its identity, credentials and sessions. The source
is deleted after its transferable links and owned data move.

`auth.run(future)` and `run_with_user(identity,future)` isolate current user/session
state. There is no global fallback identity. `Auth::bind_stream` captures the intended
actor while setup is authenticated; deferred polls restore it without inheriting
a different consumer task. HTTP setup and uncaptured bodies mask ambient actors
for both buffered and streamed routes. WebSocket actions and sends use fresh
scopes and recheck the durable session. Routes still own cookie/CSRF policies,
public response shape and permission to act on an account.

Tests are in `auth/tests/`: actual RSA proofs and localhost JWK transport, isolated
async users, and disposable MariaDB registration/session/recovery/suspension/link
cases. No external authentication service is contacted.

Define additional account fields with `IdentityModel::define` and select that
model with `Auth::with_identity_model`. Registration runs its configured record
behavior inside the transaction that admits the credential and bearer. Use
`identity_record` to load the same app fields for a verified account. Use
`AuthOptions::identity_table` to select the table and migrate its app-owned
fields before enabling the model.

Ordinary bearer checks share verification within `Auth::run`. Committed
revocation invalidates the scope's checks. Recent authentication checks the
stored issuance window independently. Arbitrary custom persistence adapters
and a provider-config registry builder are open. The default bearer expiry is
30 days and reset expiry is one hour. Epoch
millisecond projections are typed rather than JavaScript Date instances. JWT
signing keys are constrained to 2048–8192 bit RSA. OAuth access and refresh
tokens belong to the application service that requests them.
