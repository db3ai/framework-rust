//! Source-controlled table definitions in the portable db3/tables format.

mod definition;
mod models;
mod release;
mod store;

pub use definition::{
	TableDefinition, TableDesignError, TableFieldDefinition, TableFieldType, TableLink,
	parse_table_definition, serialize_table_definition,
};
pub use models::{compile_table_models, table_schema};
pub use release::{TableMigrationArtifact, TableRelease};
pub use store::{FileTableDefinitionStore, StoredTableDefinition};
