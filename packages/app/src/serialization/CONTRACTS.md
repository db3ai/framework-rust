# Serialization contract review

Reviewed TypeScript `Serializer.ts`, `SerializationRegistry.ts`, the wire
types and the service-owned serializer tests.

The envelope contains `format`, `version`, `name` and `state`. Register
each name with its concrete runtime type. A root exports state once and
the registered constructor validates the restored state. JSON state can
contain registered clean, saved records through the `$platform` marker.
The limits are 64 levels, 20,000 values, four million UTF-16 units across
text and keys, and 256 model references. Validate the entire envelope
before queries or reconstruction. Up to eight distinct references load at
once. Repeated references to the same model and typed ID share one current
record. Missing rows and failed queries have distinct public codes.
Ordinary saved numbers restore at binary64 precision. Writing an integer
requires an exact conversion. Numeric model keys also require a safe integer.
The saved JSON entry point reports numeric overflow and excessive depth at
the affected field. It keeps record identity fields at the last allowed level.

Rust uses the `Serializable` trait, a typed constructor and `RuntimeValue`.
Portable envelope errors share the reference code and path. The Notes
preview worker exercises current record restoration with private ownership.
[Shared wire cases](../../../../contracts/fixtures/serialization-v1.json) ·
[Shared lookup cases](../../../../contracts/fixtures/serialization-lookups-v1.json) ·
[Shared number cases](../../../../contracts/fixtures/serialization-numbers-v1.json) ·
[Shared overflow cases](../../../../contracts/fixtures/serialization-overflow-v1.json) ·
[Shared depth cases](../../../../contracts/fixtures/serialization-depth-v1.json)
