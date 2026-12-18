<!-- @db3.ai/app:start -->
## db3 Framework for Rust

Read the [installed framework instructions](framework-preview/agent-instructions.md)
before changing framework usage. Notes can print the guide from its executable
with `./target/debug/db3-demo db3-agents --instructions`.

Keep product routes, models, jobs and policy in the application. Use public
Rust crate interfaces and follow the app's runtime profile.

## Model definitions

Define models and field transformations in their owning app, then update the
model registry and commit the reviewed migration. Apply it through the app's
migration command before starting web or worker roles.

## Human and agent collaboration

Read the project's README and verify changes with its focused Cargo tests and
normal build. Report what ran and what still needs verification.
<!-- @db3.ai/app:end -->
