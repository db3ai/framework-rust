//! Validated ownership, release identity, and immutable migration payloads.

use std::str::FromStr;

use sha2::{Digest, Sha256};

use super::{MigrationError, RetiredSchema};

/// Stable owner key used for every read and write in the migration ledger.
///
/// A shared ledger uses `(owner, migration_id)` as its unique key. The owner is
/// retained verbatim; it is never flattened into an ambiguous SQL identifier.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationScope {
	owner: String,
}

impl MigrationScope {
	/// Validates a canonical app path, such as `crm` or `crm/reports`.
	pub fn new(owner: impl Into<String>) -> Result<Self, MigrationError> {
		let owner = owner.into();
		if !owner.split('/').all(valid_owner_segment) {
			return Err(MigrationError::InvalidScope);
		}
		Ok(Self { owner })
	}

	/// Returns the mandatory owner discriminator in the shared ledger.
	pub fn owner(&self) -> &str {
		&self.owner
	}

	/// Returns the framework-owned ledger table expected by a future executor.
	pub fn ledger_table(&self) -> &'static str {
		"db3_app_migrations"
	}
}

/// Checks the shared module path grammar without interpreting it as SQL.
fn valid_owner_segment(segment: &str) -> bool {
	!segment.is_empty()
		&& segment.len() <= 40
		&& segment.as_bytes()[0].is_ascii_lowercase()
		&& !segment.ends_with('_')
		&& !segment.contains("__")
		&& segment
			.bytes()
			.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Stable semantic release version used to reject package downgrades.
///
/// Prerelease identifiers and build metadata are deliberately unsupported in
/// this installation contract; migrations are released with stable packages.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReleaseVersion {
	major: u64,
	minor: u64,
	patch: u64,
}

impl ReleaseVersion {
	/// Creates a stable release from its numeric components.
	pub fn new(major: u64, minor: u64, patch: u64) -> Self {
		Self {
			major,
			minor,
			patch,
		}
	}

	/// Advances the patch version as compiled model migrations are committed.
	pub(super) fn advance_patch(self, count: usize) -> Result<Self, MigrationError> {
		let count = u64::try_from(count).map_err(|_| MigrationError::InvalidRelease)?;
		Ok(Self::new(self.major, self.minor, self.patch.checked_add(count).ok_or(MigrationError::InvalidRelease)?))
	}
}

impl FromStr for ReleaseVersion {
	type Err = MigrationError;

	/// Parses exactly three decimal components with no leading zero ambiguity.
	fn from_str(value: &str) -> Result<Self, Self::Err> {
		let parts: Vec<_> = value.split('.').collect();
		if parts.len() != 3 {
			return Err(MigrationError::InvalidRelease);
		}
		let mut numbers = [0; 3];
		for (index, part) in parts.into_iter().enumerate() {
			if part.is_empty()
				|| (part.len() > 1 && part.starts_with('0'))
				|| !part.bytes().all(|byte| byte.is_ascii_digit())
			{
				return Err(MigrationError::InvalidRelease);
			}
			numbers[index] = part.parse().map_err(|_| MigrationError::InvalidRelease)?;
		}
		Ok(Self::new(numbers[0], numbers[1], numbers[2]))
	}
}

impl std::fmt::Display for ReleaseVersion {
	/// Writes the canonical stable semantic version.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(formatter, "{}.{}.{}", self.major, self.minor, self.patch)
	}
}

/// Author-reviewed risk of the up migration, included in immutable identity.
///
/// This is an explicit declaration, not SQL analysis. The executor and reviewer
/// remain responsible for matching the declaration to the actual operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MigrationSafety {
	/// Reviewed additive operations with no intentionally destructive change.
	Additive,
	/// Potentially unsafe changes, such as a required column without a backfill.
	Unsafe,
	/// Explicitly destructive changes, such as dropping a column or table.
	Destructive,
}

/// Immutable authored migration assets and their versioned SHA-256 identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Migration {
	id: String,
	up: Vec<u8>,
	down: Option<Vec<u8>>,
	safety: MigrationSafety,
	expand: bool,
	checksum: String,
	retired: Vec<RetiredSchema>,
	drops_retired: Vec<String>,
}

impl Migration {
	/// Captures exact authored bytes and validates their sortable identifier.
	///
	/// Identifiers use 14 decimal timestamp digits followed by `_` and a
	/// lowercase slug. An authored down migration must be present before the
	/// first installation: adding or changing it changes the checksum.
	pub fn new(
		id: impl Into<String>,
		up: impl Into<Vec<u8>>,
		down: Option<Vec<u8>>,
		safety: MigrationSafety,
	) -> Result<Self, MigrationError> {
		Self::build(id.into(), up.into(), down, safety, false)
	}

	/// Declares reviewed up SQL that preserves the previous release's reads and writes.
	///
	/// The author must also preserve earlier releases still allowed to start.
	/// A down asset remains an explicit offline schema reversal.
	pub fn expand(
		id: impl Into<String>,
		up: impl Into<Vec<u8>>,
		down: Option<Vec<u8>>,
	) -> Result<Self, MigrationError> {
		Self::build(id.into(), up.into(), down, MigrationSafety::Additive, true)
	}

	/// Validates and hashes the immutable asset, including any expansion declaration.
	fn build(
		id: String,
		up: Vec<u8>,
		down: Option<Vec<u8>>,
		safety: MigrationSafety,
		expand: bool,
	) -> Result<Self, MigrationError> {
		if !valid_migration_id(&id) {
			return Err(MigrationError::InvalidId(id));
		}
		if up.is_empty() || down.as_ref().is_some_and(Vec::is_empty) {
			return Err(MigrationError::EmptyAsset(id));
		}
		let checksum = checksum(&id, &up, down.as_deref(), safety, expand);
		Ok(Self {
			id,
			up,
			down,
			safety,
			expand,
			checksum,
			retired: Vec::new(),
			drops_retired: Vec::new(),
		})
	}

	/// Binds a reviewed retirement or cleanup to the immutable forward asset.
	pub fn with_retirement(
		mut self,
		retired: Vec<RetiredSchema>,
		drops_retired: Vec<String>,
	) -> Result<Self, MigrationError> {
		if retired.is_empty() && drops_retired.is_empty() {
			return Ok(self);
		}
		if !self.expand
			|| (!retired.is_empty() && !drops_retired.is_empty())
			|| !self.retired.is_empty()
			|| !self.drops_retired.is_empty()
			|| retired.iter().any(|item| !item.is_valid())
			|| drops_retired.iter().any(|id| !valid_migration_id(id))
		{
			return Err(MigrationError::InvalidRetirement(self.id));
		}
		let metadata = serde_json::to_vec(&(&retired, &drops_retired))
			.map_err(|_| MigrationError::InvalidRetirement(self.id.clone()))?;
		let mut digest = Sha256::new();
		digest.update(b"db3-migration-retirement-v1\0");
		hash_part(&mut digest, self.checksum.as_bytes());
		hash_part(&mut digest, &metadata);
		self.checksum = format!("{:x}", digest.finalize());
		self.retired = retired;
		self.drops_retired = drops_retired;
		Ok(self)
	}

	/// Lists the objects still available to the release before retirement.
	pub fn retired(&self) -> &[RetiredSchema] {
		&self.retired
	}

	/// Lists earlier retirement assets required by this cleanup.
	pub fn drops_retired(&self) -> &[String] {
		&self.drops_retired
	}

	/// Returns the immutable ordered migration identifier.
	pub fn id(&self) -> &str {
		&self.id
	}

	/// Returns exact authored forward bytes without interpretation or execution.
	pub fn up(&self) -> &[u8] {
		&self.up
	}

	/// Returns an explicit reversal, if authored before the asset was installed.
	pub fn down(&self) -> Option<&[u8]> {
		self.down.as_deref()
	}

	/// Returns the reviewed forward risk classification included in the hash.
	pub fn safety(&self) -> MigrationSafety {
		self.safety
	}

	/// Reports the author's explicit compatibility declaration for forward execution.
	pub fn is_expand(&self) -> bool {
		self.expand
	}

	/// Returns a lowercase SHA-256 digest of the complete immutable definition.
	pub fn checksum(&self) -> &str {
		&self.checksum
	}
}

/// Restricts identifiers to sortable, path-free ASCII migration asset names.
fn valid_migration_id(id: &str) -> bool {
	let bytes = id.as_bytes();
	(16..=128).contains(&bytes.len())
		&& bytes[..14].iter().all(u8::is_ascii_digit)
		&& bytes[14] == b'_'
		&& bytes[15].is_ascii_lowercase()
		&& bytes[16..]
			.iter()
			.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

/// Hashes a domain-separated, length-prefixed encoding to prevent concatenation ambiguity.
fn checksum(
	id: &str,
	up: &[u8],
	down: Option<&[u8]>,
	safety: MigrationSafety,
	expand: bool,
) -> String {
	let mut digest = Sha256::new();
	digest.update(if expand {
		b"db3-migration-expand-v1\0".as_slice()
	} else {
		b"db3-migration-asset-v1\0".as_slice()
	});
	hash_part(&mut digest, id.as_bytes());
	digest.update([match safety {
		MigrationSafety::Additive => 0,
		MigrationSafety::Unsafe => 1,
		MigrationSafety::Destructive => 2,
	}]);
	hash_part(&mut digest, up);
	match down {
		Some(bytes) => {
			digest.update([1]);
			hash_part(&mut digest, bytes);
		}
		None => digest.update([0]),
	}
	format!("{:x}", digest.finalize())
}

/// Adds one byte string with its fixed-width length before its unmodified bytes.
fn hash_part(digest: &mut Sha256, bytes: &[u8]) {
	digest.update((bytes.len() as u64).to_be_bytes());
	digest.update(bytes);
}
