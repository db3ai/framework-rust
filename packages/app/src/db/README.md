# Field-composed records

A `Model` registers immutable concrete field definitions. Every `ActiveRecord`
binds its own mutable `BoundField` instances. Fields own parsing, validation,
storage conversion, query normalization, safe output, defaults, dirty state,
and schema/UI metadata. The record coordinates their lifecycle and SQL.
There is no central semantic `FieldType` enum.

```rust
use db3_app::db::{Field, Model, Value};
use db3_app::db::fields::{EmailField, PasswordField, StringField, UlidField};

let users = Model::new("users", "id", vec![
	Field::new("id", UlidField::default()),
	Field::new("email", EmailField::default()).required().unique(),
	Field::new("name", StringField::new(120)),
	Field::new("password", PasswordField::new(app.passwords())).required(),
])?;
let mut user = users.create(&database);
// The generated identifier already exists; it is not delayed until save.
let id = user.get("id")?.cloned();
user.set("email", Value::Text(" STEVE@EXAMPLE.COM ".into()))?;
```

## Concrete fields

Each implementation is in its own file under `fields/`.

| Family | Implementations |
| --- | --- |
| Text and identifiers | `StringField`, `TextField`, `EmailField`, `UrlField`, `CharUuidField`, `UlidField`, `ChoiceStringField` |
| Numeric and time | `IntegerField`, `BigIncrementsField`, `DecimalField`, `BooleanField`, `TimestampField` |
| Structured values | `JsonField`, `JsonStringField`, `StringListField`, `VectorField` |
| Secrets and relations | `PasswordField`, `EncryptedJsonField`, `LinkField` |

`TextField` is the long-text implementation. `JsonStringField::text()` and
`::long_text()` provide the existing JSON text aliases. `CharUuidField`
validates supplied UUIDs; it does not generate one. ULID generation can be
`Application`, `Database`, or `None`, including for non-primary fields.
`Model::new` owns primary-key identity, so a secondary ULID is not accidentally
a second primary key.

Decimals use exact `Value::Decimal(String)` instead of binary floats. SQL
precision, scale, integer bounds and finite vector inputs are validated before
writes. String limits retain UTF-16 counting for existing client compatibility.
`DecimalField::json_number(true)` optionally projects a finite JSON number for
an existing numeric browser contract. Stored and typed values stay exact;
the JSON projection accepts the precision limits of binary floating point and
is opt-in. The default JSON projection remains an exact decimal string.
Timestamps normalize UTC; framework-created pools set the SQL session to UTC.
Externally supplied pools must use UTC as well.

## Lifecycle and extension contract

`FieldDefinition` creates record-specific `BoundField` state and contributes
schema and query conversion. `ScalarCodec` supplies a reusable scalar-state
implementation. Special fields and application fields can implement
`BoundField` directly, including private state and multiple physical columns.
Model construction rejects overlapping column ownership, and save rejects
writes to columns the contributing field does not own.

Use `Field::label` and `Model::new_with_label_fields` to describe fields and
row labels for Cloud's Database view. A custom `FieldDefinition` or
`ScalarCodec` can supply its own `field_settings`. Publish the registered
models with `db::field_settings::write_field_settings` after the app's
approved migrations. The function uses the app's MariaDB connection and
refreshes the definitions in one batch.
[Notes field settings example](../../../../docs/EDITION.md#describe-tables-in-cloud)

Creation evaluates independent defaults and application-generated identifiers.
Hydration never generates absent values. Assignment parses input; async
`validate()` and `save()` aggregate `FieldError { field, code, message }` without
retaining input values. Successful writes commit state; failed writes retain
pending changes for retry. Even equal-value explicit assignment is dirty until
success. Persisted primary keys remain immutable through both normal assignment
and direct bound-field APIs.

MariaDB 10.5 or newer hydrates inserts through `INSERT ... RETURNING`. MySQL
reloads by the supplied or auto-incremented primary key. The insert and hydration
run inside one transaction. [MariaDB INSERT RETURNING](https://mariadb.com/docs/server/reference/sql-statements/data-manipulation/inserting-loading-data/insertreturning) · [MySQL INSERT](https://dev.mysql.com/doc/refman/9.7/en/insert.html)

Custom hydration
performs conversion only and must not acquire the owning database pool; relation
loading runs explicitly after hydration. Updates write
only field-prepared columns. `Database::transaction` runs a callback on an explicit
`TransactionScope`; `Database::begin` returns a unique commit/rollback owner.
`Model::create_in/query_in`, relation loads and hydrated records retain that exact
connection. Nested owners use savepoints; closed handles never fall back to the
pool. Callback errors/panics roll back before returning and cancellation revokes
the scope. Reload records after completing their transaction.

`query.select(&["name"])` retains the primary key while leaving other fields
unloaded. `query.includes("embedding")` explicitly loads a normally unselected
field. Required unloaded fields are neither validated nor overwritten during
updates. `hidden` only controls output; it is independent from selection.
`fill()` accepts known fillable fields while protecting primary/generated values;
trusted application code can use `set()` explicitly. `to_json()` delegates safe
field output and distinguishes omitted values from explicit null.

## Query native vectors

Declare a VECTOR column with `VectorField::new(dimensions)` and select the
engine with `.with_dialect(settings.dialect())`. MariaDB is the default and
adds a cosine index for required fields. MySQL uses the existing SQLx binary
bindings. For a MySQL raw projection, use `CAST(embedding AS BINARY)` and
keep the field alias. [MySQL VECTOR type](https://dev.mysql.com/doc/refman/9.7/en/vector.html)

Scope the MariaDB query with trusted predicates and add a cosine projection.

```rust
let rows = model.query(database)
	.where_eq("owner", Value::Text(owner))?
	.where_vector_similar_to("embedding", vector, VectorSimilarityOptions {
		max_distance: Some(0.25),
		..Default::default()
	})?
	.limit(10)
	.all().await?;
```

Read the computed score with `record.vector_distance("distance")`. The cutoff
also applies to `count`. Set `alias` to name the score and set `order` to
`Some(VectorOrder::Farthest)` or `None` to change the ordering. Explicit
`includes("embedding")` also reads the raw vector when trusted code needs it.
[Storage contract](../../../../contracts/README.md#store-a-native-vector)

Password fields retain committed hashes, pending plaintext and prepared hashes
separately, expose null to normal reads and always omit public output. Their
typed `PasswordState::verify_password()` checks only the committed credential.
Hashing uses a bounded blocking lane. Encrypted JSON receives `app.security()?`,
uses table/column authenticated context, and always omits public output. Both
preserve the existing TypeScript formats and reject direct query predicates.

## Link related records

Assign an ID or a JSON object containing the target's logical primary key.
`LinkState::reference()` returns an `EntityRef` with explicit, shared cached
loading; ordinary reads and output expose the FK identifier. Explicit
`LinkState::include(database)` enables nested safe JSON without dirtying the FK.
`query.with_relation("author")` batches target lookups, shares repeated target
identities, and keeps an explicit transaction scope. `load_in/include_in` provide
the corresponding explicit relation operations inside a transaction.
Target records must belong to the canonical target model. Circular models supply
`LinkField::target_schema(table, primary_key_field)` before the model is built;
the resolver is used after construction and its actual key metadata is checked.

## Trash and restore records

`Model::with_soft_deletes("deletedAt")` opts a model into a nullable timestamp
marker protected from request filling. Queries exclude deleted rows by
default. Use `with_trashed/only_trashed/without_trashed` to choose a visibility
scope for reads and bulk writes. Use an owner predicate when applying
`delete/restore/force_delete`. A trash or restore leaves unrelated pending
fields available for a later save. An expanded link to a trashed target
displays null.

## Page and filter records

Use field-composed predicates and a stable order before applying
`offset` and `limit`. Clone the query to fetch both a page and its
`count` or `count_field` under the same scope.
[Shared query contract](../../../../contracts/README.md#page-and-filter-records)

## Patch matching records

`Query::patch` writes trusted logical fields through their codecs in one
scoped update. A query created with `Model::query_in` uses that transaction.
[Shared bulk update contract](../../../../contracts/README.md#patch-matching-records)

## Monitor database queries

`Database::connect` reads the common `PLATFORM_QUERY_MONITOR` settings.
Use `database.executor()` for monitored SQLx operations and explicit
`TransactionScope` methods for monitored transactional SQL.
`with_query_monitor_category` attributes queries to an async operation.
`query_monitor()` exposes recent entries, clearing, and subscriptions.

Use `with_query_monitor` to configure a programmatic monitor. When bindings
are enabled, record inserts and updates capture their prepared values.
For explicit SQLx queries, pass diagnostic values with
`executor().with_bindings(values)`. Close the database to drain its owned
Devtools sender.
[Shared monitoring contract](../../../../contracts/README.md#monitor-database-queries)

## Project joined rows

Create a `Projection` with fields from `ProjectionField::from_model` or
`ProjectionField::new`. `named` changes the logical output key. `alias`
changes the SQL result label and preserves the source field's storage context.
Use `default` for a missing or NULL input. Read a bound SQL query through
`from_mysql_row`, or pass a decoded `DbRow` to `from_row`.
Cast native MariaDB dates to character results when selecting timestamp fields
into a custom SQLx projection, as the Notes overview does.

`app_data` keeps typed public values. `to_json` and serde use field-owned
display values. Reuse the same projection for independent rows. Use the
ordinary `Database` or `TransactionScope` to issue the authorized query.
[Notes overview source](../../../../apps/demo/src/note_overview.rs)

## Application Backups

Register an app-owned `BackupHandler` on the active database. Clones share
the registration. The hook receives a JSON object and returns the app's
receipt. Calling it before registration returns `BackupNotConfigured`.

```rust
database.set_backup_handler(Arc::new(|request| Box::pin(create_archive(request))));
let receipt = database.backup(request).await?;
```

The application owns the dump, storage and restore policy.
[Runnable Notes example](../../../../docs/EDITION.md#back-up-an-application-database)

## Behaviors, schemas and tests

Named model behaviors and record-local overrides still run before save/delete.
`before_save` runs after record creation has generated IDs, before validation and
write preparation. `Model::extend` copies definitions and registered behaviors.
After-commit events remain separate work.

`Model::schemas()` exposes columns, indexes, defaults and foreign keys. App
installation checks every declared physical column, including compound fields.
`SchemaSnapshot::from_models` collects deterministic portable metadata;
`SchemaPlan::between` reports safe and blocked changes and renders reviewed SQL.
`migrations::inspect_schema` checks a version-one snapshot against live MariaDB.
Authored migration execution and rollback belong to `AppManager`.
`Model::validation_rules(RequestPolicy)` derives request
validation while protecting generated and lifecycle fields. Frontend field hints are metadata; Vue form rendering is not
part of this database implementation.

All database tests live in `db/tests/`; migrations retain `db/migrations/tests/`.
Cargo registers service-local integration test paths explicitly. Shared
`testing/` helpers create disposable local MariaDB schemas and remove them on
ordinary failures and panics. Missing database configuration fails rather than
silently skipping coverage.
