# Immutable migration planning

`db3_app::db::migrations` validates app-owned migration assets against a complete
ledger snapshot and returns an immutable install or explicit rollback plan.
Planning changes no installation state. The durable
[`AppManager` installer](../../apps/installation/README.md) consumes this planning
boundary, owns the ledger/lock and explicitly executes reviewed install and
authored rollback SQL.

Use `inspect_schema(pool, &snapshot)` to read a version-one MariaDB catalog.
`InspectionSnapshot` accepts the TypeScript model snapshot format. The report
indicates exact match and whether the app can accept observed nullability changes.
[Schema inspection guide](../../../../../docs/EDITION.md#inspect-live-database-schema)

```rust
use db3_app::db::migrations::{
	Migration, MigrationHistory, MigrationPolicy, MigrationSafety,
	MigrationScope, MigrationSet, ReleaseVersion,
};

let scope = MigrationScope::new("crm/reports")?;
let migration = Migration::new(
	"20261109000100_create_reports",
	b"CREATE TABLE crm__reports_reports (id BIGINT PRIMARY KEY)".to_vec(),
	Some(b"DROP TABLE crm__reports_reports".to_vec()),
	MigrationSafety::Additive,
)?;
let package = MigrationSet::new(
	scope.clone(),
	"1.0.0".parse::<ReleaseVersion>()?,
	vec![migration],
)?;
let history = MigrationHistory::empty(scope);
let plan = package.plan_install(&history, MigrationPolicy::default())?;
assert_eq!(plan.steps().len(), 1);
// `plan.steps()[0].bytes()` is a reviewed asset, not executed SQL.
```

The app definition owns `MigrationSet`; the set's owner and release must match
its canonical app path and manifest release. Assets can come from bundled source
or package bytes such as `include_bytes!`. Stable releases use canonical numeric
`major.minor.patch` versions; prereleases and build metadata are not supported.

Every asset has an immutable timestamp/slug identifier, exact up bytes, optional
authored down bytes, and a reviewed forward risk classification. A versioned,
domain-separated SHA-256 encoding includes the identifier, risk, payload lengths,
and both directions. Splitting the same concatenated bytes differently cannot
reuse the same identity. Adding a reversal after an asset has been installed is
an immutable-history change and is refused.

`MigrationSafety` is an author/reviewer declaration, **not SQL analysis**. Default
policy permits additive steps. Unsafe changes require `allow_unsafe`; destructive
changes require `allow_destructive`. These grants are separate. This planner does
not inspect arbitrary authored SQL or enforce table ownership inside SQL, or
prove that an author labeled a destructive statement correctly.

Use `Migration::expand` for a reviewed additive change that the previous release
can serve through. Its checksum includes the expansion declaration. `plan_expand`
requires every pending step to carry that declaration. Use
[`AppManager::expand`](../../apps/installation/README.md#expand-a-schema-before-replacing-the-runtime)
to verify the installed release and apply the plan.

## History and owner isolation

The installer's shared ledger table is `db3_app_migrations`. Its unique key includes
both the canonical owner path and migration identifier. Every read and update
filters the owner; `crm/reports` and `crm_reports` remain different owners.
No owner path is interpolated into a SQL table identifier. The table is named by
the installation contract; explicit installer initialization creates it.

Supply all retained ledger entries in source order, including failed, pending,
and rolled-back entries. The planner refuses:

- missing, changed, unknown, duplicated, or reordered history;
- changed up/down bytes, changed risk declarations, or malformed checksums;
- another owner's history or a package version downgrade;
- incomplete or failed execution, which needs a separate repair workflow;
- applied entries after a rolled-back suffix or missing release metadata;
- a rolled-back entry whose immutable asset has no authored reversal.

Currently applied entries must form a complete prefix. Reversed entries form an
optional suffix and retain their checksums permanently. Reinstall plans their
original up bytes again, followed by any newer assets. It cannot silently accept
edited or deleted history after rollback.

`MigrationPlan::baseline()` captures the entire reviewed history. A plan is a
review artifact, not an authorization to execute against later changed state.
The installer acquires the maintenance lock, reloads all durable history,
and replans before applying operations. It records pending/failure states and
provides explicit inspected repair for partial MariaDB DDL; a database
transaction cannot promise to undo every schema change.

## Rollback and uninstall

`plan_rollback()` returns exactly one operation: the latest currently applied
asset's pre-authored down bytes. It always requires `allow_destructive: true` and
refuses an absent reversal. A successful executor must mark the asset rolled back
while retaining its fingerprint and highest installed release. It must stop or
quiesce affected consumers before reversal; a ledger lock does not drain workers.

Uninstall has no migration-planning operation here and never calls rollback
automatically. The installation layer retains tables, data, fingerprints and
release history across uninstall. `AppManager::rollback` executes the guarded
authored reversal and `repair_rollback` handles inspected uncertain reversals.
`Database::transaction` supplies explicit scoped transactional data changes.
Boot currently verifies
declared model tables and columns, not every type, index or default.

## Adopt an existing schema

Use `AppManager::install_with_baseline` with a `MigrationBaseline` for a
reviewed owner. Supply its model and authored table snapshot, the names of
its owned tables, and the result columns of any required authored views.
The manager checks the live catalog on the guarded maintenance connection
and commits the adopted identities, rollback fences and enabled release
together. Later authored work uses the usual migration path.
[Shared adoption contract](../../../../../contracts/README.md#adopt-an-existing-schema)

## Reviewed schema generation

`SchemaSnapshot::from_models` collects real field columns, native indexes and
foreign keys into sorted portable versioned data. `hash` commits to that exact
metadata. `SchemaPlan::between(previous, desired)` deterministically classifies
new tables, nullable/defaulted columns, unconstrained safe widenings and blocked
existing-data changes. A blocked operation prevents rendering the entire plan;
destructive policy can promote only supported explicit removals.

`render_sql` validates portable plan declarations again before producing MariaDB
SQL. Static text defaults use hexadecimal literals; arbitrary SQL expressions
require authored assets. JSON remains the native MariaDB alias so validation is
retained. `migration(id, policy)` freezes forward SQL for review. Configure a
`ModelMigrationSource` with the canonical scope, initial release, authored
migration prefix and baseline snapshot. `make` writes a reviewed artifact
with its resulting snapshot. Load `release` into the app's `MigrationSet`.
Each generated asset advances the patch version in the original owner's ledger.

In Notes, run `db:make-migration NAME`, review and commit the artifact under
`db3/model-migrations`, then run `db:migrate` and `db:check`. Source
generation runs offline in development. `db:check` inspects catalog
requirements and the installed migration history.
[Shared migration workflow](../../../../../contracts/README.md#generate-migrations-from-models)

## Verification

```sh
cargo test -p db3-app db::migrations:: --lib
```

Unit tests in `db/migrations/tests/` exercise immutable source drift, checksum boundary ambiguity, scope
isolation, corrupted/reordered/missing history, policy refusal, failed execution,
version ordering, authored rollback and retained-history reinstall. They make no
database or filesystem changes. The `db_schema` integration target separately
executes generated table/FK/JSON/default/alter SQL in a disposable MariaDB schema;
`app_rollback` covers real guarded reversal and inspected repair.
