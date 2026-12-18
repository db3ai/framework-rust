# Reviewed TypeScript contract

Reviewed TypeScript `validation/index.ts`, the README, examples and `tests/validation.test.ts` before implementing this pure request boundary.

`validate` returns unchanged object data and all `Failure` records. Use
`assert_valid` to receive the data or an aggregate error. Nonobjects are
checked as empty objects. Rules address declared top-level fields.

Typed `Rule` variants cover presence, types, formats, numeric and length
bounds, membership and regular expressions. `Rule::parse` compiles shorthand
such as `integer`, `maxLength:120` and `regex:/^[a-z]+$/i`. `message` overrides
the public failure message. Length counts UTF-16 code units in text. Finite
numeric strings keep their input type, including hexadecimal, binary and
octal notation. The email check uses the ASCII pattern and a 254-unit cap.
The URL check uses the Rust URL parser and requires HTTP or HTTPS and a
dotted hostname.

Slash-delimited regexes support deterministic `i`, `m`, `s` and `u` flags. Stateful JavaScript `g`/`y`, duplicate or unknown flags, lookaround and backreferences are rejected because Rust's regex engine has different capabilities. Submitted values are intentionally omitted from public failures and exception text.

`Model::validation_rules` derives rules from the request policy and the
model's fields. For partial updates, validate the subset that was supplied.
Model conversion and application authorization still apply when writing.
The shared tests exercise presence, input preservation, regex flags, numeric
notation, choice comparison and public failures.
[Notes example](../../../../apps/demo/src/note_routes.rs) ·
[Versioned cases](../../../../contracts/fixtures/request-validation-v1.json)
