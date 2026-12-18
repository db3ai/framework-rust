//! Offline source generation for an application's compiled model registry.

use std::{
	fs, io,
	io::Write,
	path::{Path, PathBuf},
};

use chrono::{NaiveDateTime, TimeDelta, Utc};
use serde::Serialize;

use super::{
	files::{invalid_schema, read_embedded_model_migrations},
	read_schema_migrations, Migration, MigrationPolicy, MigrationScope, MigrationSet,
	MigrationSourceError, ReleaseVersion, SchemaError, SchemaMigrationArtifact, SchemaPlan,
	SchemaSnapshot,
};

/// A compiled registry's versioned origin and directory of generated changes.
pub struct ModelMigrationSource {
	pub directory: PathBuf,
	pub scope: MigrationScope,
	pub baseline: SchemaSnapshot,
	pub authored: Vec<Migration>,
	pub initial_release: ReleaseVersion,
}

/// Opt-ins shared by shell and programmatic source generation.
#[derive(Default)]
pub struct MakeModelMigrationOptions<'a> {
	pub name: Option<&'a str>,
	pub environment: &'a str,
	pub retire: bool,
	pub drop_retired: bool,
	pub unique_indexes: bool,
}

/// Observable generation result, including the review plan for blocked changes.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MakeModelMigrationResult {
	pub generated: bool,
	pub blocked: bool,
	pub file: Option<PathBuf>,
	pub plan: SchemaPlan,
}

impl ModelMigrationSource {
	/// Verifies that compiled models match the checked-in schema before constructing the installable release.
	pub fn release(&self, desired: &SchemaSnapshot) -> Result<MigrationSet, MigrationSourceError> {
		self.release_scoped(desired, None, None)
	}

	/// Binds a reviewed feature history to its owned tables and declared application version.
	pub(crate) fn release_scoped(
		&self,
		desired: &SchemaSnapshot,
		table_prefix: Option<&str>,
		assets: Option<&[(&str, &[u8])]>,
	) -> Result<MigrationSet, MigrationSourceError> {
		check_table_ownership(desired, table_prefix)?;
		let (generated, previous) = self.history(table_prefix, assets)?;
		if previous.hash().map_err(invalid_schema)? != desired.hash().map_err(invalid_schema)? {
			return Err(invalid_schema(
				"models differ from the committed migration snapshot; run db:make-migration",
			));
		}
		self.bind(generated, table_prefix.is_some())
	}

	/// Writes an immutable migration and its resulting snapshot as one atomic source file.
	pub fn make(
		&self,
		desired: &SchemaSnapshot,
		options: MakeModelMigrationOptions<'_>,
	) -> Result<MakeModelMigrationResult, MigrationSourceError> {
		self.make_scoped(desired, options, None)
	}

	/// Uses the same source lock and planner for both host and feature generation.
	pub(crate) fn make_scoped(
		&self,
		desired: &SchemaSnapshot,
		options: MakeModelMigrationOptions<'_>,
		table_prefix: Option<&str>,
	) -> Result<MakeModelMigrationResult, MigrationSourceError> {
		if options
			.environment
			.trim()
			.eq_ignore_ascii_case("production")
		{
			return Err(invalid_schema(
				"migration source generation is unavailable in production",
			));
		}
		if options.drop_retired && (options.retire || options.unique_indexes) {
			return Err(invalid_schema("choose retirement cleanup or model changes"));
		}
		check_table_ownership(desired, table_prefix)?;
		fs::create_dir_all(&self.directory)?;
		let _lock = GenerationLock::acquire(&self.directory)?;
		let (mut history, previous) = self.history(table_prefix, None)?;
		let mut plan = if options.retire {
			SchemaPlan::retire(&previous, desired)
		} else {
			SchemaPlan::between(&previous, desired)
		}
		.map_err(invalid_schema)?;
		if options.drop_retired {
			if plan.from_hash != plan.to_hash {
				return Ok(MakeModelMigrationResult {
					generated: false,
					blocked: true,
					file: None,
					plan,
				});
			}
			plan = SchemaPlan::drop_retired(
				desired,
				&self.bind(history.clone(), table_prefix.is_some())?,
			)
			.map_err(invalid_schema)?;
		}
		if options.unique_indexes {
			plan.allow_unique_indexes(desired);
		}
		let mut result = MakeModelMigrationResult {
			generated: false,
			blocked: false,
			file: None,
			plan,
		};
		let policy = MigrationPolicy::default();
		match result.plan.render_sql(policy) {
			Ok(sql) if sql.is_empty() => return Ok(result),
			Err(SchemaError::Blocked(_)) => {
				result.blocked = true;
				return Ok(result);
			}
			Err(error) => return Err(invalid_schema(error)),
			Ok(_) => {}
		}
		let last = self
			.authored
			.iter()
			.chain(&history)
			.map(Migration::id)
			.max();
		let id = next_model_migration_id(Utc::now().naive_utc(), options.name, last)?;
		let artifact = SchemaMigrationArtifact::from_plan(&result.plan, desired, &id, policy)?;
		let file_name = format!("{id}.json");
		let (migration, _) =
			artifact
				.clone()
				.read_asset(&file_name, &result.plan.from_hash, "model")?;
		history.push(migration);
		self.bind(history, table_prefix.is_some())?;
		let file = self.directory.join(file_name);
		write_artifact(&file, &artifact)?;
		result.generated = true;
		result.file = Some(file);
		Ok(result)
	}

	/// Reads validated source history using the model-specific checksum domain.
	fn history(
		&self,
		prefix: Option<&str>,
		assets: Option<&[(&str, &[u8])]>,
	) -> Result<(Vec<Migration>, SchemaSnapshot), MigrationSourceError> {
		check_table_ownership(&self.baseline, prefix)?;
		let history = match assets {
			Some(assets) => read_embedded_model_migrations(assets, self.baseline.clone())?,
			None => read_schema_migrations(&self.directory, self.baseline.clone(), "model")?,
		};
		check_table_ownership(&history.1, prefix)?;
		Ok(history)
	}

	/// Preserves the app's declared version or advances the host's patch release for each addition.
	fn bind(
		&self,
		mut generated: Vec<Migration>,
		feature: bool,
	) -> Result<MigrationSet, MigrationSourceError> {
		let release = if feature {
			self.initial_release
		} else {
			self.initial_release
				.advance_patch(generated.len())
				.map_err(invalid_schema)?
		};
		generated.extend(self.authored.iter().cloned());
		generated.sort_by(|left, right| left.id().cmp(right.id()));
		MigrationSet::new(self.scope.clone(), release, generated).map_err(invalid_schema)
	}
}

/// Prevents feature generation from editing tables outside the app's prefix.
fn check_table_ownership(
	snapshot: &SchemaSnapshot,
	prefix: Option<&str>,
) -> Result<(), MigrationSourceError> {
	if let Some(prefix) = prefix {
		if let Some(table) = snapshot
			.tables
			.values()
			.find(|table| !table.name.starts_with(prefix))
		{
			return Err(invalid_schema(format!(
				"app migration table {:?} must begin with {prefix:?}",
				table.name
			)));
		}
	}
	Ok(())
}

/// Holds exclusive generation ownership across reading, reviewing and publishing source.
struct GenerationLock(PathBuf);

impl GenerationLock {
	/// Acquires an exclusive lock file in the migration source directory.
	fn acquire(directory: &Path) -> Result<Self, MigrationSourceError> {
		let path = directory.join(".generation.lock");
		match fs::OpenOptions::new()
			.write(true)
			.create_new(true)
			.open(&path)
		{
			Ok(_) => Ok(Self(path)),
			Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Err(invalid_schema(
				"migration source generation already holds the lock",
			)),
			Err(error) => Err(error.into()),
		}
	}
}

impl Drop for GenerationLock {
	/// Releases the generation reservation after success or ordinary failure.
	fn drop(&mut self) {
		let _ = fs::remove_file(&self.0);
	}
}

/// Keeps generated names ordered despite successive edits within the same second or a clock adjustment.
fn next_model_migration_id(
	mut now: NaiveDateTime,
	name: Option<&str>,
	last: Option<&str>,
) -> Result<String, MigrationSourceError> {
	const CLOCK: &str = "%Y%m%d%H%M%S";
	if let Some(last) = last {
		let stamp = last
			.get(..14)
			.ok_or_else(|| invalid_schema("invalid existing migration identifier"))?;
		let previous = NaiveDateTime::parse_from_str(stamp, CLOCK).map_err(invalid_schema)?;
		if now.signed_duration_since(previous).num_seconds() <= 0 {
			now = previous
				.checked_add_signed(TimeDelta::seconds(1))
				.ok_or_else(|| invalid_schema("migration timestamp is out of range"))?;
		}
	}
	Ok(format!(
		"{}_{}",
		now.format(CLOCK),
		name.unwrap_or("update_models")
	))
}

/// Publishes the complete file without replacing any earlier committed generation.
fn write_artifact(
	file: &Path,
	asset: &SchemaMigrationArtifact,
) -> Result<(), MigrationSourceError> {
	let temporary = file.with_file_name(format!(".migration-{}", ulid::Ulid::new()));
	let mut handle = fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(&temporary)?;
	let result = (|| {
		let formatter = serde_json::ser::PrettyFormatter::with_indent(b"\t");
		let mut serializer = serde_json::Serializer::with_formatter(&mut handle, formatter);
		asset.serialize(&mut serializer).map_err(invalid_schema)?;
		handle.write_all(b"\n")?;
		handle.sync_all()?;
		drop(handle);
		fs::hard_link(&temporary, file)?;
		Ok(())
	})();
	let _ = fs::remove_file(&temporary);
	result
}
