//! Reviewed native migration history for one application's portable table files.

use std::{path::Path, sync::Arc};

use serde::{Deserialize, Serialize};

use super::models::{compile_normalized, designed_table_schema};
use super::{FileTableDefinitionStore, TableDesignError};
use crate::db::migrations::{
	read_schema_migrations, Migration, MigrationError, MigrationPolicy, MigrationScope,
	MigrationSet, ReleaseVersion, SchemaMigrationArtifact, SchemaPlan, SchemaSnapshot,
};
use crate::db::Model;

/// A committed migration in the existing file-designed tables format.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableMigrationArtifact(SchemaMigrationArtifact);

impl TableMigrationArtifact {
	/// Freezes reviewed SQL and the resulting table schema in one artifact.
	pub fn from_plan(
		plan: &SchemaPlan,
		snapshot: &SchemaSnapshot,
		id: &str,
		policy: MigrationPolicy,
	) -> Result<Self, TableDesignError> {
		SchemaMigrationArtifact::from_plan(plan, snapshot, id, policy)
			.map(Self)
			.map_err(invalid_schema)
	}
}

/// A model registry bound to the matching sequence of committed table migrations.
pub struct TableRelease {
	pub models: Vec<Arc<Model>>,
	migrations: Vec<Migration>,
}

impl TableRelease {
	/// Loads the entire project release before a role opens its database connection.
	pub fn load(project: &Path) -> Result<Self, TableDesignError> {
		let definitions =
			FileTableDefinitionStore::new(project.join("db3/tables")).definitions()?;
		let models = compile_normalized(&definitions)?;
		let desired = designed_table_schema(&definitions, &models)?;
		let (migrations, last) = read_schema_migrations(
			&project.join("db3/table-migrations"),
			SchemaSnapshot::default(),
			"table",
		)
		.map_err(invalid_schema)?;
		if desired.hash().map_err(invalid_schema)? != last.hash().map_err(invalid_schema)? {
			return Err(TableDesignError::Invalid("table designs differ from their reviewed migrations; generate and commit a table migration".into()));
		}
		Ok(Self { models, migrations })
	}

	/// Reports whether this source tree has a committed table migration history.
	pub fn is_empty(&self) -> bool {
		self.migrations.is_empty()
	}

	/// Binds the reviewed artifacts to their separately managed app migration owner.
	pub fn migration_set(&self, owner: &str) -> Result<MigrationSet, MigrationError> {
		let patch =
			u64::try_from(self.migrations.len()).map_err(|_| MigrationError::InvalidRelease)?;
		MigrationSet::new(
			MigrationScope::new(owner)?,
			ReleaseVersion::new(1, 0, patch),
			self.migrations.clone(),
		)
	}
}

/// Translates reviewed-source errors into the retained table design contract.
fn invalid_schema(error: impl std::fmt::Display) -> TableDesignError {
	TableDesignError::Invalid(error.to_string())
}
