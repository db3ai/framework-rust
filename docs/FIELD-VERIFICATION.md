# Concrete fields and service-owned tests — 2026-11-09

The full workspace gate passed **138 tests**, with zero failures, ignored tests,
or missing-infrastructure skips. MariaDB integration tests used uniquely named
local disposable schemas; the harness verified that no new test schemas remained.
The existing local account was supplied through environment variables without
printing credentials. Tests did not touch production databases.

Validation commands:

```sh
cargo fmt --all --check
cargo clippy --offline --workspace --all-targets -- -D warnings
cargo test --offline --workspace
```

The test command ran with `DB3_TEST_DATABASE_URL` set to the local test account.
The environment allowed localhost SQL and the HTTP adapter's WebSocket listener.
Build artifacts and Cargo cache were outside the source tree.

| Coverage | Tests |
| --- | ---: |
| Framework unit contracts, including scalar fields and security | 80 |
| Existing ActiveRecord lifecycle | 1 |
| Safe app installation, uninstall and recovery | 11 |
| Custom field lifecycle, projections, defaults and identity protection | 9 |
| Scalar, generated-ID and native-vector storage | 3 |
| Explicit relations, cached loads and self-reference | 6 |
| Queue/worker concurrency and durable recovery | 13 |
| Installed app runtime composition | 2 |
| Scheduler durability and concurrent replicas | 7 |
| Password/encrypted storage and failure recovery | 2 |
| Reusable Hello app | 1 |
| HTTP/WebSocket adapter | 2 |
| Pure helper | 1 |

Independent Node fixtures verify existing scrypt hashes and AES-GCM ciphertext.
Database cases prove exact decimal storage beyond IEEE-754 integer precision,
UTC timestamps, normalized predicates, binary native vectors, database-generated
ULIDs, dirty-state retention after failed SQL, and encrypted-column projection
safety. A third-party compound field proves extension without changing record
dispatch. Primary-key guards are exercised through normal assignment, direct
bound-field mutation, and mutation during custom write preparation.

The first real-database run exposed SQLx's incomplete named-column map for
MariaDB insert-returning results. Hydration now resolves validated names from
row metadata and decodes by ordinal; subsequent SQL suites and the complete
workspace gate passed. Insert hydration remains transactional.

Every app service's tests are under its own `tests/` directory. Cargo explicitly
registers the service-local integration targets. Shared disposable-schema support
lives under `src/testing/` and is compiled only by test targets. No inline app
service test bodies remain. A source check also found no function documentation
gaps. The previous centralized test files were relocated with their behavior
preserved; ActiveRecord now fails explicitly when test infrastructure is missing.

This verifies the field increment, not full framework parity. SQL dialects beyond
MariaDB, automatic schema diffs, public transaction/session APIs, authentication,
media/storage, and real Vue SSR/hydration remain tracked in `PORTING.md`. No fresh
performance benchmark or production deployment was performed for this change.
