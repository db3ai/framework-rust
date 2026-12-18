# Security providers

`Security` owns AES-256-GCM encryption, configured with an explicit 32-byte key.
The host shares it through `App::security()` with `EncryptedJsonField` definitions;
`AppOptions::security_key` or `APP_KEY` supplies the persistent key.
`App::passwords()` shares the password provider. Key generation
is explicit; creating a field never generates or replaces an application key.

Local setup can call `ensure_app_key(project_directory)` and pass the returned
key to `AppOptions::security_key`. Runtime startup uses `read_app_key` when it
needs the saved setting without provisioning one.

Ciphertext uses the existing db3 format:

```text
security:1:aes-256-gcm:<base64url IV>:<base64url tag>:<base64url ciphertext>
```

The 12-byte IV is independently generated for every encryption and the tag is
16 bytes. Fields authenticate `table:column` as additional data, so ciphertext
cannot be copied between physical field locations without detection. Decoded values
are available to explicit backend reads; field JSON output always omits them.

`ScryptPasswordHash` preserves db3's existing password format and default parameters:

```text
scrypt$1$16384$8$1$64$<salt hex text>$<derived key hex>
```

Compatibility requires deriving with the UTF-8 salt text, matching the original
Node implementation. Hashing and verification run with `spawn_blocking` behind two
process-wide permits. A cancelled async caller does not release capacity while its
blocking job is still running. Stored costs are validated against memory and work
bounds before a job is scheduled; comparisons use constant-time equality.

`PasswordState` separates committed hashes, pending plaintext, and prepared hashes.
SQL failures preserve the pending change for retry. Successful persistence commits
the hash and clears zeroizing plaintext storage. Ordinary field reads return null,
public JSON omits passwords, and direct queries are rejected.

Tests live in `security/tests/`, with secret-field contracts and real MariaDB
round trips in `db/tests/`. Independent Node fixtures verify existing hash and
ciphertext compatibility. This service provides encryption and password hashing;
it does not claim complete authentication, session, or key-rotation parity.

`Security::derive(purpose, length)` derives 1 to 64 bytes for a distinct
application-owned purpose using the established db3 HKDF-SHA256 configuration.
The cross-edition security fixture checks its output.
