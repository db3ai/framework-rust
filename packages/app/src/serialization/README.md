# Serialization

`Serializer` has an explicit `SerializationRegistry` for stable root type names,
constructors, and canonical model identities. A `Serializable` root exports its
complete constructor state once. Registered constructors rebuild private state;
Rust never serializes executable code or invokes arbitrary nested constructors.

The wire envelope preserves the existing format:

```json
{"format":"platform.serialized-object","version":1,"name":"report.request","state":{}}
```

`RuntimeValue` contains JSON, arrays/objects, or explicit clean persisted
`Arc<ActiveRecord>` references. Model references store the stable registered name
and primary key, reload current database state, and share one restored Arc for
repeated identities. Unsaved, dirty, trashed, unregistered, missing-ID and unsafe numeric
IDs fail. The `$platform` key is reserved for framework markers.

Saved number state uses binary64 rounding. The literal `9007199254740993`
restores as `9007199254740992` and remains available through an integer
accessor. Authored integers that would lose precision fail serialization.
Keep exact larger integers as decimal strings. Negative zero fails validation.
Call `deserialize_json::<Request>(&bytes, &database)` to restore saved JSON
bytes. Numeric overflow and excessive nesting fail at their field path. A
record marker at depth 63 keeps its scalar identity fields. Use `deserialize` when
the caller has already decoded the envelope into a `serde_json::Value`.

Complete envelope and state validation happens before constructor invocation or
any database lookup. Bounds retain the TypeScript contract: 64 levels, 20,000
values, 4M UTF-16 text/key units and 256 model references. Errors contain a stable
safe code and path; missing rows differ from operational restoration failures.
Explicit constructor objects visit numeric array indices before other keys
in the map's order. Saved objects visit numeric array indices before other keys
in document order.
Error paths retain up to 500 UTF-16 code units.
Rust ownership prevents plain-value cycles; unsupported Rust runtime values must
be converted deliberately into this explicit state representation.

Register the same root type and model identities in every worker. Registration
trims surrounding ECMAScript whitespace and accepts 1–200 ASCII letters,
digits or characters from `@._:/-`. Repeated pairs retain the first
constructor. Conflicting pairs fail. Stored envelopes and references resolve
names exactly. The Notes preview worker checks the current owner when the
serializer restores a note.
The serializer admits up to eight distinct lookups at once after validation.
A failed lookup stops the constructor from running. [Notes example](../../../../apps/demo/src/note_previews.rs)

Wire and real MariaDB reference tests live in `serialization/tests/`. Soft-delete
filtering follows the database model's explicit soft-delete metadata and ordinary
query scope.
[Diagnostic cases](../../../../contracts/fixtures/serialization-diagnostics-v1.json) ·
[Number cases](../../../../contracts/fixtures/serialization-numbers-v1.json) ·
[Overflow cases](../../../../contracts/fixtures/serialization-overflow-v1.json) ·
[Depth cases](../../../../contracts/fixtures/serialization-depth-v1.json)
