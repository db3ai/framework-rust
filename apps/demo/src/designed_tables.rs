//! Release maintenance for file-designed tables independently of the embedded Notes schema.

use std::path::Path;
use std::sync::Arc;

use db3_app::apps::{
	AppDefinition, AppManagementError, AppManager, AppManifest, InstallationState,
	InstallationStatus, ModelDefinition,
};
use db3_app::db::field_settings::write_field_settings;
use db3_app::db::migrations::{MigrationError, MigrationPolicy, ReleaseVersion};
use db3_app::db::tables::TableRelease;
use db3_app::db::{Database, Model};

use super::{DemoResult, schema::installed_app};

const OWNER: &str = "notes_tables";

/// The source registry and its immutable, independently versioned migration definition.
pub(super) struct DesignedTables {
	models: Vec<Arc<Model>>,
	definition: Option<AppDefinition>,
}

impl DesignedTables {
	/// Reads and validates the project's committed source before creating runtime services.
	pub(super) fn load() -> DemoResult<Self> {
		let release = TableRelease::load(Path::new("."))?;
		let definition = if release.is_empty() {
			None
		} else {
			let migrations = release.migration_set(OWNER)?;
			let mut definition = AppDefinition::new(AppManifest::new(
				OWNER,
				"Notes table designs",
				migrations.release().to_string(),
			)?);
			definition.models.extend(
				release
					.models
					.iter()
					.map(|model| ModelDefinition::new(model.table(), Arc::clone(model))),
			);
			definition.migrations = Some(migrations);
			Some(definition)
		};
		Ok(Self {
			models: release.models,
			definition,
		})
	}

	/// Returns the separately installed scope when this release owns table migrations.
	pub(super) fn definition(&self) -> Option<&AppDefinition> {
		self.definition.as_ref()
	}

	/// Detects missing reviewed history before applying any of the host's other migrations.
	pub(super) async fn preflight(
		&self,
		manager: &AppManager,
	) -> DemoResult<Option<InstallationStatus>> {
		let installed = installed_app(manager, OWNER).await?;
		match (self.version(), &installed) {
			(None, Some(_)) => {
				return Err(
					"restore the committed Notes table migrations for this database".into(),
				);
			}
			(Some(version), Some(row)) if row.version > *version => {
				return Err("use the latest Notes table migrations to apply schema changes".into());
			}
			_ => {}
		}
		Ok(installed)
	}

	/// Installs the initial table release or applies its next reviewed expansion.
	pub(super) async fn migrate(
		&self,
		manager: &AppManager,
		installed: Option<InstallationStatus>,
	) -> DemoResult {
		let Some(version) = self.version() else {
			return Ok(());
		};
		if installed
			.as_ref()
			.is_some_and(|row| row.state == InstallationState::Enabled)
		{
			match manager.expand(OWNER).await {
				Ok(_) => return Ok(()),
				Err(AppManagementError::Migration(MigrationError::NotAnExpansion(_)))
					if installed.as_ref().is_some_and(|row| row.version < *version) => {}
				Err(error) => return Err(error.into()),
			}
		}
		manager.install(OWNER, MigrationPolicy::default()).await?;
		Ok(())
	}

	/// Requires the authored tables to participate in an installed runtime release.
	pub(super) async fn require_ready(&self, manager: &AppManager) -> DemoResult {
		let Some(version) = self.version() else {
			return Ok(());
		};
		let installed = installed_app(manager, OWNER).await?;
		if !installed
			.is_some_and(|row| row.state == InstallationState::Enabled && row.version >= *version)
		{
			return Err("apply the Notes table migrations before starting a runtime role".into());
		}
		Ok(())
	}

	/// Refreshes Cloud's metadata for both Notes and its designed tables after migration.
	pub(super) async fn publish(&self, database: &Database, note: &Model) -> DemoResult {
		let models: Vec<_> = std::iter::once(note)
			.chain(self.models.iter().map(Arc::as_ref))
			.collect();
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &models).await?;
		Ok(())
	}

	/// Returns the native release identity derived from the retained migration history.
	fn version(&self) -> Option<&ReleaseVersion> {
		self.definition
			.as_ref()?
			.migrations
			.as_ref()
			.map(|set| set.release())
	}
}
