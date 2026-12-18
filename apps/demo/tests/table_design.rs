//! Runs the existing table-design contract against the framework selected by Notes.

#[path = "../../../packages/app/src/testing/mod.rs"]
mod support;
#[path = "../../../packages/app/src/db/migrations/tests/table_design_contract.rs"]
mod table_design;
