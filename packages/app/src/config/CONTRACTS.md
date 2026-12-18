# Reviewed TypeScript contract

Reviewed TypeScript `Config.ts`, `env.ts`, the README, examples and service tests.

`Config::from_json` stores an immutable object without converting values. `value`, `read`, `get_or` and `contains` follow own-object dot paths; empty segments are invalid, arrays are not traversed, and explicit null or empty data differs from absence. Typed fallbacks apply only to absent settings. `all` exposes a shared immutable view. `Config::new`, `get`, `has` and `get_or_env` preserve the original Rust bootstrap string API; an explicit blank setting suppresses environment fallback.

`Env` reads its source on every access. `new` accepts supplied values,
`from_source` accepts a live lookup, and `process` reads the inherited
environment. `string` preserves raw input. `required` checks for a nonempty
raw string. Typed readers trim whitespace and treat blank values as absent.
Errors identify the setting and the expected shape.

Numeric readers support finite decimal and scientific notation and unsigned
hexadecimal, binary and octal. `integer` uses signed 64-bit values.
`integer_number` matches TypeScript's double-precision integer reader.
JSON reads retain accurate double precision through the pinned
`serde_json` parser.

`define_config` preserves the supplied Rust settings value. Reading `Env` into application settings creates the snapshot; the reader itself remains live. Neither service discovers `.env` files, mutates process variables, or validates application-specific configuration schemas.

Notes captures its upload setting before its web role assembles routes.
[Shared configuration contract](../../../../contracts/README.md#read-application-configuration)
