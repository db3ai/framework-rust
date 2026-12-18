//! Model-owned migration source for editable feature apps.

use std::path::Path;

use crate::db::migrations::{
	MakeModelMigrationOptions, MakeModelMigrationResult, Migration, MigrationScope,
	ModelMigrationSource, SchemaSnapshot,
};

use super::{AppDefinition, AppError, AppPath};

/// Starting schema and any older hand-authored assets owned by a feature.
#[derive(Clone, Default)]
pub struct ModelMigrations {
	/// Schema before the first generated migration. A new feature starts empty.
	pub baseline: SchemaSnapshot,
	/// Existing immutable migrations that establish the baseline.
	pub authored: Vec<Migration>,
	/// Reviewed JSON files embedded by a packaged feature, keyed by filename.
	pub assets: Option<&'static [(&'static str, &'static [u8])]>,
}

/// Generates an app's reviewed source under the project root without opening the host.
pub fn make_app_migration(
	project: &Path,
	definitions: &[AppDefinition],
	id: &str,
	options: MakeModelMigrationOptions<'_>,
) -> Result<MakeModelMigrationResult, AppError> {
	let owner = AppPath::new(id)?;
	let mut siblings = definitions;
	let mut selected = None;
	for part in owner.as_str().split('/') {
		let mut matches = siblings
			.iter()
			.filter(|definition| definition.manifest.id == part);
		let definition = matches
			.next()
			.ok_or_else(|| AppError::new(format!("unknown app {id:?}")))?;
		if matches.next().is_some() {
			return Err(AppError::new(format!("ambiguous app {id:?}")));
		}
		siblings = &definition.children;
		selected = Some(definition);
	}
	let definition = selected.ok_or_else(|| AppError::new(format!("unknown app {id:?}")))?;
	if definition
		.model_migrations
		.as_ref()
		.is_some_and(|history| history.assets.is_some())
	{
		return Err(AppError::new(format!(
			"app {owner} uses immutable release assets; generate in its source project"
		)));
	}
	let (source, desired) = source(definition, &owner, project)?;
	source
		.make_scoped(&desired, options, Some(&owner.table_prefix()))
		.map_err(|error| AppError::new(format!("app {owner}: {error}")))
}

/// Resolves one local feature to immutable assets before application admission.
pub(super) fn bind(definition: &mut AppDefinition, owner: &AppPath) -> Result<(), AppError> {
	let Some(history) = &definition.model_migrations else {
		return Ok(());
	};
	if definition.migrations.is_some() {
		return Err(AppError::new(format!(
			"app {owner} has multiple migration sources"
		)));
	}
	let (source, desired) = source(definition, owner, Path::new("."))?;
	definition.migrations = Some(
		source
			.release_scoped(&desired, Some(&owner.table_prefix()), history.assets)
			.map_err(|error| AppError::new(format!("app {owner}: {error}")))?,
	);
	Ok(())
}

/// Uses only the selected definition's models and the canonical feature history directory.
fn source(
	definition: &AppDefinition,
	owner: &AppPath,
	project: &Path,
) -> Result<(ModelMigrationSource, SchemaSnapshot), AppError> {
	definition.manifest.validate()?;
	let migrations = definition
		.model_migrations
		.as_ref()
		.ok_or_else(|| AppError::new(format!("app {owner} has no model migration definition")))?;
	let models: Vec<_> = definition
		.models
		.iter()
		.map(|model| model.model.clone())
		.collect();
	let desired =
		SchemaSnapshot::from_models(&models).map_err(|error| AppError::new(error.to_string()))?;
	Ok((
		ModelMigrationSource {
			directory: project
				.join("db3")
				.join("app-migrations")
				.join(owner.as_str()),
			scope: MigrationScope::new(owner.as_str())
				.map_err(|error| AppError::new(error.to_string()))?,
			baseline: migrations.baseline.clone(),
			authored: migrations.authored.clone(),
			initial_release: definition.manifest.version.parse().map_err(
				|error: crate::db::migrations::MigrationError| AppError::new(error.to_string()),
			)?,
		},
		desired,
	))
}
