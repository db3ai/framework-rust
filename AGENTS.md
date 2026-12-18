# Rust db3 framework instructions

This workspace is an independent Rust implementation of the db3 application
framework. The TypeScript framework is a behavioral reference, not a build input.

- Keep framework behavior in `packages/app/src/{service}` and HTTP-server code in
  adapter crates such as `packages/http-axum`.
- Keep the application service hub responsible for composition and lifecycle;
  services own their contracts and behavior.
- Use tabs for indentation and Rust documentation comments for public APIs and
  non-obvious functions, types and fields.
- Keep each application service section's unit and integration tests in its own
  `tests/` directory. Register unit modules with `#[cfg(test)]` and `#[path]`
  when needed; do not put inline test bodies in production source files.
- Register service-owned integration targets explicitly in the crate manifest.
  Shared fixture support may live in `packages/app/src/testing/`; it is test
  infrastructure and must not be exported as a product service.
- Add observable behavior tests with real service components. Use disposable
  databases for integration tests and simulate only external providers.
- Build and test the Rust workspace without invoking npm or editing the
  TypeScript framework.
- Track parity in `PORTING.md`; do not describe an unimplemented service as
  complete.
