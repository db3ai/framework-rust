//! Version-one source files shared by compiled-model and table-design migrations.

use std::{fmt, fs, io, io::ErrorKind, path::Path};

use serde::{Deserialize, Serialize};

use super::{
	Migration, MigrationPolicy, MigrationSafety, RetiredSchema, SchemaPlan, SchemaSnapshot,
};

/// Filesystem and reviewed-source validation failures.
#[derive(Debug)]
pub enum MigrationSourceError {
	Io(io::Error),
	Invalid(String),
}

impl fmt::Display for MigrationSourceError {
	/// Reports why the migration source could not be read or written.
	fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Io(error) => error.fmt(output),
			Self::Invalid(message) => output.write_str(message),
		}
	}
}

impl std::error::Error for MigrationSourceError {}

impl From<io::Error> for MigrationSourceError {
	/// Preserves an I/O error from file collection or publication.
	fn from(error: io::Error) -> Self {
		Self::Io(error)
	}
}

/// A committed plan and its resulting model snapshot in the version-one source format.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaMigrationArtifact {
	format: u8,
	from: String,
	snapshot: SchemaSnapshot,
	migration: SchemaMigration,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaMigration {
	id: String,
	phase: SchemaMigrationPhase,
	up: Vec<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	down: Vec<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	retired: Vec<RetiredSchema>,
	#[serde(
		default,
		rename = "dropsRetired",
		skip_serializing_if = "Vec::is_empty"
	)]
	drops_retired: Vec<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum SchemaMigrationPhase {
	Expand,
	Contract,
}

impl SchemaMigrationArtifact {
	/// Freezes reviewed SQL and its desired schema for the project to commit as one migration.
	pub fn from_plan(
		plan: &SchemaPlan,
		snapshot: &SchemaSnapshot,
		id: &str,
		policy: MigrationPolicy,
	) -> Result<Self, MigrationSourceError> {
		let migration = plan.migration(id, policy).map_err(invalid_schema)?;
		if snapshot.hash().map_err(invalid_schema)? != plan.to_hash {
			return Err(MigrationSourceError::Invalid(
				"table migration snapshot differs from its plan".into(),
			));
		}
		let sql = String::from_utf8(migration.up().to_vec()).map_err(invalid_schema)?;
		Ok(Self {
			format: 1,
			from: plan.from_hash.clone(),
			snapshot: snapshot.clone(),
			migration: SchemaMigration {
				id: migration.id().into(),
				phase: match migration.safety() {
					MigrationSafety::Additive => SchemaMigrationPhase::Expand,
					MigrationSafety::Unsafe | MigrationSafety::Destructive => {
						SchemaMigrationPhase::Contract
					}
				},
				up: vec![sql],
				down: Vec::new(),
				retired: migration.retired().to_vec(),
				drops_retired: migration.drops_retired().to_vec(),
			},
		})
	}

	/// Validates the file's identity and adds its reviewed lineage to the immutable ledger fingerprint.
	pub(super) fn read_asset(
		self,
		file: &str,
		previous: &str,
		description: &str,
	) -> Result<(Migration, SchemaSnapshot), MigrationSourceError> {
		let definition = self.migration;
		if self.format != 1 || file != format!("{}.json", definition.id) || self.from != previous {
			return Err(MigrationSourceError::Invalid(
				"migration format, ID or predecessor schema does not match".into(),
			));
		}
		if definition.up.is_empty()
			|| definition
				.up
				.iter()
				.chain(&definition.down)
				.any(|sql| sql.trim().is_empty())
		{
			return Err(MigrationSourceError::Invalid(
				"migrations require nonempty SQL".into(),
			));
		}
		let next = self.snapshot.hash().map_err(invalid_schema)?;
		let up = format!(
			"-- db3 {description} schema {previous} -> {next}\n{}",
			definition.up.join(";\n")
		);
		let down = (!definition.down.is_empty()).then(|| definition.down.join(";\n").into_bytes());
		let asset = match definition.phase {
			SchemaMigrationPhase::Expand => Migration::expand(definition.id, up.into_bytes(), down),
			SchemaMigrationPhase::Contract => Migration::new(
				definition.id,
				up.into_bytes(),
				down,
				MigrationSafety::Destructive,
			),
		}
		.and_then(|asset| asset.with_retirement(definition.retired, definition.drops_retired))
		.map_err(invalid_schema)?;
		Ok((asset, self.snapshot))
	}
}

/// Reads sorted, regular native migration files and follows their predecessor links.
pub fn read_schema_migrations(
	directory: &Path,
	baseline: SchemaSnapshot,
	description: &str,
) -> Result<(Vec<Migration>, SchemaSnapshot), MigrationSourceError> {
	let mut files = match fs::read_dir(directory) {
		Ok(entries) => entries.collect::<Result<Vec<_>, _>>()?,
		Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
		Err(error) => return Err(error.into()),
	};
	files.sort_by_key(fs::DirEntry::file_name);
	let assets = files
		.into_iter()
		.filter(|file| {
			file.path()
				.extension()
				.and_then(|extension| extension.to_str())
				== Some("json")
		})
		.map(|file| {
			let name = file.file_name().into_string().map_err(|_| {
				MigrationSourceError::Invalid("migration filenames must be UTF-8".into())
			})?;
			if !file.file_type()?.is_file() {
				return Err(MigrationSourceError::Invalid(format!(
					"{name} must be a regular migration file"
				)));
			}
			Ok((name, fs::read(file.path())?))
		});
	read_assets(assets, baseline, description)
}

/// Reads an embedded feature history with the same ordering and hashes as editable files.
pub(super) fn read_embedded_model_migrations(
	assets: &[(&str, &[u8])],
	baseline: SchemaSnapshot,
) -> Result<(Vec<Migration>, SchemaSnapshot), MigrationSourceError> {
	let mut ordered = assets.to_vec();
	ordered.sort_by_key(|(name, _)| *name);
	read_assets(ordered.into_iter().map(Ok), baseline, "model")
}

/// Resolves each migration from its predecessor and retains its immutable fingerprint.
fn read_assets<N: AsRef<str>, B: AsRef<[u8]>>(
	assets: impl IntoIterator<Item = Result<(N, B), MigrationSourceError>>,
	mut snapshot: SchemaSnapshot,
	description: &str,
) -> Result<(Vec<Migration>, SchemaSnapshot), MigrationSourceError> {
	if !matches!(description, "table" | "model") {
		return Err(invalid_schema("unknown schema migration source"));
	}
	let mut last = snapshot.hash().map_err(invalid_schema)?;
	let mut migrations = Vec::new();
	for asset in assets {
		let (name, data) = asset?;
		let name = name.as_ref();
		let definition: SchemaMigrationArtifact = serde_json::from_slice(data.as_ref())
			.map_err(|error| MigrationSourceError::Invalid(format!("migration {name}: {error}")))?;
		let (asset, next) = definition
			.read_asset(name, &last, description)
			.map_err(|error| {
				MigrationSourceError::Invalid(format!("table migration {name}: {error}"))
			})?;
		migrations.push(asset);
		last = next.hash().map_err(invalid_schema)?;
		snapshot = next;
	}
	Ok((migrations, snapshot))
}

/// Translates schema and asset validation failures for a file-owned migration release.
pub(super) fn invalid_schema(error: impl std::fmt::Display) -> MigrationSourceError {
	MigrationSourceError::Invalid(error.to_string())
}
