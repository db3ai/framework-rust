//! Immutable migration assets and fail-closed installation/rollback planning.
//!
//! Catalog inspection reads metadata. AppManager owns migration execution and
//! reloads history under its lock without assuming that MariaDB DDL is transactional.

mod asset;
mod files;
mod history;
mod inspection;
pub(crate) use inspection::inspect_schema_on;
mod model_generation;
mod planner;
mod schema;

pub use asset::{Migration, MigrationSafety, MigrationScope, ReleaseVersion};
pub use files::{read_schema_migrations, MigrationSourceError, SchemaMigrationArtifact};
pub use history::{HistoryEntry, HistoryStatus, MigrationHistory};
pub use inspection::{
	inspect_schema, InspectionColumn, InspectionForeignKey, InspectionIndex, InspectionIndexColumn,
	InspectionReport, InspectionSnapshot, InspectionTable,
};
pub use model_generation::{MakeModelMigrationOptions, MakeModelMigrationResult, ModelMigrationSource};
pub use planner::{
	MigrationDirection, MigrationPlan, MigrationPolicy, MigrationSet, MigrationStep,
};
pub use schema::{
	BlockedChange, RetiredSchema, SchemaChange, SchemaColumn, SchemaError, SchemaForeignKey,
	SchemaIndex, SchemaPlan, SchemaSnapshot, SchemaTable,
};

/// A definition, immutable-history, or migration-policy violation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MigrationError {
	/// An owner path does not follow the canonical app namespace grammar.
	InvalidScope,
	/// A release is not a stable, canonical `major.minor.patch` version.
	InvalidRelease,
	/// An asset identifier is not a sortable timestamp and lowercase slug.
	InvalidId(String),
	/// An up or explicitly supplied down asset contains no bytes.
	EmptyAsset(String),
	/// An asset identifier occurs more than once.
	DuplicateId(String),
	/// Assets are not in strictly increasing identifier order.
	AssetOrder(String),
	/// Stored history belongs to a different app owner.
	ScopeMismatch,
	/// Stored history cannot be matched to the complete ordered asset prefix.
	HistoryMismatch(String),
	/// A stored checksum is malformed or differs from the immutable asset.
	ChecksumMismatch(String),
	/// An earlier attempt is pending or failed and requires explicit repair.
	IncompleteHistory(String),
	/// Applied entries occur after rolled-back entries, or release metadata is absent.
	InvalidHistory,
	/// Installation or rollback was requested using an older package release.
	VersionDowngrade,
	/// An up step requires an explicit unsafe or destructive policy grant.
	UnsafeMigration(String),
	/// An up step was never declared compatible with a running previous release.
	NotAnExpansion(String),
	/// A retirement or cleanup asset has invalid metadata or a missing predecessor.
	InvalidRetirement(String),
	/// A database already in use needs a separate retirement release before cleanup.
	RetirementOrder { migration: String, waiting: String },
	/// Rollback requires an explicit destructive policy grant.
	DestructiveRollback,
	/// There is no currently applied migration to roll back.
	NothingToRollback,
	/// The last applied migration has no authored down asset.
	MissingReversal(String),
}

impl std::fmt::Display for MigrationError {
	/// Describes the rejected operation without printing migration content.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::InvalidScope => formatter.write_str("invalid migration owner path"),
			Self::InvalidRelease => formatter.write_str("invalid stable release version"),
			Self::InvalidId(id) => write!(formatter, "invalid migration identifier: {id}"),
			Self::EmptyAsset(id) => write!(formatter, "empty migration asset: {id}"),
			Self::DuplicateId(id) => write!(formatter, "duplicate migration identifier: {id}"),
			Self::AssetOrder(id) => write!(formatter, "migration assets are out of order: {id}"),
			Self::ScopeMismatch => {
				formatter.write_str("migration history belongs to another owner")
			}
			Self::HistoryMismatch(id) => {
				write!(
					formatter,
					"migration history is not a complete asset prefix: {id}"
				)
			}
			Self::ChecksumMismatch(id) => write!(formatter, "migration checksum changed: {id}"),
			Self::IncompleteHistory(id) => {
				write!(
					formatter,
					"migration requires explicit failure recovery: {id}"
				)
			}
			Self::InvalidHistory => formatter.write_str("migration history state is inconsistent"),
			Self::VersionDowngrade => formatter.write_str("migration package downgrade is refused"),
			Self::UnsafeMigration(id) => {
				write!(formatter, "migration requires explicit policy: {id}")
			}
			Self::NotAnExpansion(id) => {
				write!(formatter, "migration requires offline maintenance: {id}")
			}
			Self::InvalidRetirement(id) => write!(formatter, "invalid schema retirement at {id}"),
			Self::RetirementOrder { migration, waiting } => write!(
				formatter,
				"apply the schema retirement in an earlier release before dropping its storage: {migration} waits for {waiting}"
			),
			Self::DestructiveRollback => {
				formatter.write_str("rollback requires explicit destructive permission")
			}
			Self::NothingToRollback => formatter.write_str("no applied migration to roll back"),
			Self::MissingReversal(id) => {
				write!(formatter, "migration has no authored reversal: {id}")
			}
		}
	}
}

impl std::error::Error for MigrationError {}

#[cfg(test)]
mod tests;
