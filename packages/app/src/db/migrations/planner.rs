//! Deterministic planning after complete ownership and history validation.

use std::collections::{HashMap, HashSet};

use super::{
	HistoryStatus, Migration, MigrationError, MigrationHistory, MigrationSafety, MigrationScope,
	ReleaseVersion,
};

/// Explicit operator policy for potentially unsafe forward or reverse changes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MigrationPolicy {
	/// Allows forward operations classified as unsafe by their author/reviewer.
	pub allow_unsafe: bool,
	/// Allows destructive forward operations and explicitly authored reversals.
	pub allow_destructive: bool,
}

/// Immutable source collection for one version of one app.
#[derive(Clone, Debug)]
pub struct MigrationSet {
	scope: MigrationScope,
	release: ReleaseVersion,
	migrations: Vec<Migration>,
}

impl MigrationSet {
	/// Validates unique, strictly ordered immutable assets without reordering them.
	pub fn new(
		scope: MigrationScope,
		release: ReleaseVersion,
		migrations: Vec<Migration>,
	) -> Result<Self, MigrationError> {
		let mut seen = HashSet::new();
		let mut outstanding = HashMap::new();
		let mut retired = HashSet::new();
		let mut previous: Option<&str> = None;
		for migration in &migrations {
			if !seen.insert(migration.id()) {
				return Err(MigrationError::DuplicateId(migration.id().into()));
			}
			if previous.is_some_and(|id| id >= migration.id()) {
				return Err(MigrationError::AssetOrder(migration.id().into()));
			}
			for item in migration.retired() {
				if !retired.insert(item) {
					return Err(MigrationError::InvalidRetirement(migration.id().into()));
				}
			}
			if !migration.retired().is_empty() {
				outstanding.insert(migration.id(), migration.retired());
			}
			for id in migration.drops_retired() {
				let items = outstanding
					.remove(id.as_str())
					.ok_or_else(|| MigrationError::InvalidRetirement(migration.id().into()))?;
				for item in items {
					retired.remove(item);
				}
			}
			previous = Some(migration.id());
		}
		Ok(Self {
			scope,
			release,
			migrations,
		})
	}

	/// Returns the owner and shared-ledger identity of this source collection.
	pub fn scope(&self) -> &MigrationScope {
		&self.scope
	}

	/// Returns the stable package release represented by these immutable assets.
	pub fn release(&self) -> &ReleaseVersion {
		&self.release
	}

	/// Returns validated migration source in its explicit execution order.
	pub fn migrations(&self) -> &[Migration] {
		&self.migrations
	}

	/// Plans pending or previously rolled-back forward assets after validating all history.
	///
	/// A successful empty plan means the snapshot has no schema work, not that a
	/// package has been durably installed. No rows or resources are changed.
	pub fn plan_install(
		&self,
		history: &MigrationHistory,
		policy: MigrationPolicy,
	) -> Result<MigrationPlan, MigrationError> {
		let applied = self.validate_history(history)?;
		let mut steps = Vec::new();
		for migration in &self.migrations[applied..] {
			if applied > 0 {
				for id in migration.drops_retired() {
					if !self.migrations[..applied]
						.iter()
						.any(|candidate| candidate.id() == id)
					{
						return Err(MigrationError::RetirementOrder {
							migration: migration.id().into(),
							waiting: id.clone(),
						});
					}
				}
			}
			let permitted = match migration.safety() {
				MigrationSafety::Additive => true,
				MigrationSafety::Unsafe => policy.allow_unsafe,
				MigrationSafety::Destructive => policy.allow_destructive,
			};
			if !permitted {
				return Err(MigrationError::UnsafeMigration(migration.id().into()));
			}
			steps.push(MigrationStep::new(
				migration,
				migration.up(),
				migration.safety(),
			));
		}
		Ok(MigrationPlan {
			direction: MigrationDirection::Up,
			scope: self.scope.clone(),
			release: self.release,
			baseline: history.clone(),
			steps,
		})
	}

	/// Plans forward changes only if every pending asset was authored as an expansion.
	pub fn plan_expand(&self, history: &MigrationHistory) -> Result<MigrationPlan, MigrationError> {
		let plan = self.plan_install(history, MigrationPolicy::default())?;
		let first = self.migrations.len() - plan.steps().len();
		if let Some(asset) = self.migrations[first..]
			.iter()
			.find(|asset| !asset.is_expand())
		{
			return Err(MigrationError::NotAnExpansion(asset.id().into()));
		}
		Ok(plan)
	}

	/// Plans only the latest applied reversal with explicit destructive permission.
	///
	/// An executor must retain that asset's immutable fingerprint and mark it
	/// rolled back; it must not delete the ledger row. Uninstall never calls this
	/// operation. Consumers must be stopped before a schema reversal is executed.
	pub fn plan_rollback(
		&self,
		history: &MigrationHistory,
		policy: MigrationPolicy,
	) -> Result<MigrationPlan, MigrationError> {
		let applied = self.validate_history(history)?;
		if !policy.allow_destructive {
			return Err(MigrationError::DestructiveRollback);
		}
		let index = applied
			.checked_sub(1)
			.ok_or(MigrationError::NothingToRollback)?;
		let migration = &self.migrations[index];
		let down = migration
			.down()
			.ok_or_else(|| MigrationError::MissingReversal(migration.id().into()))?;
		Ok(MigrationPlan {
			direction: MigrationDirection::Down,
			scope: self.scope.clone(),
			release: history.release().ok_or(MigrationError::InvalidHistory)?,
			baseline: history.clone(),
			steps: vec![MigrationStep::new(
				migration,
				down,
				MigrationSafety::Destructive,
			)],
		})
	}

	/// Validates every retained fingerprint and returns the currently applied prefix length.
	fn validate_history(&self, history: &MigrationHistory) -> Result<usize, MigrationError> {
		if history.scope() != &self.scope {
			return Err(MigrationError::ScopeMismatch);
		}
		let mut applied = 0;
		let mut saw_rollback = false;
		for (index, entry) in history.entries().iter().enumerate() {
			let migration = self
				.migrations
				.get(index)
				.filter(|migration| migration.id() == entry.id)
				.ok_or_else(|| MigrationError::HistoryMismatch(entry.id.clone()))?;
			if entry.checksum.len() != 64
				|| !entry
					.checksum
					.bytes()
					.all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
				|| entry.checksum != migration.checksum()
			{
				return Err(MigrationError::ChecksumMismatch(entry.id.clone()));
			}
			match entry.status {
				HistoryStatus::Applied if !saw_rollback => applied += 1,
				HistoryStatus::Applied => return Err(MigrationError::InvalidHistory),
				HistoryStatus::RolledBack if migration.down().is_some() => saw_rollback = true,
				HistoryStatus::RolledBack => return Err(MigrationError::InvalidHistory),
				HistoryStatus::Pending | HistoryStatus::Failed => {
					return Err(MigrationError::IncompleteHistory(entry.id.clone()));
				}
			}
		}
		if !history.entries().is_empty() && history.release().is_none() {
			return Err(MigrationError::InvalidHistory);
		}
		if history
			.release()
			.is_some_and(|release| release > self.release)
		{
			return Err(MigrationError::VersionDowngrade);
		}
		Ok(applied)
	}
}

/// Whether a reviewed plan applies forward assets or one authored reversal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MigrationDirection {
	/// Apply each pending up asset in increasing identifier order.
	Up,
	/// Reverse only the latest applied asset, retaining its history fingerprint.
	Down,
}

/// A reviewed immutable operation; its bytes have not been executed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationStep {
	id: String,
	checksum: String,
	bytes: Vec<u8>,
	safety: MigrationSafety,
}

impl MigrationStep {
	/// Copies one validated operation into an immutable standalone plan.
	fn new(migration: &Migration, bytes: &[u8], safety: MigrationSafety) -> Self {
		Self {
			id: migration.id().into(),
			checksum: migration.checksum().into(),
			bytes: bytes.into(),
			safety,
		}
	}

	/// Returns the ledger identifier of the planned operation.
	pub fn id(&self) -> &str {
		&self.id
	}

	/// Returns the complete source identity, including both up and down payloads.
	pub fn checksum(&self) -> &str {
		&self.checksum
	}

	/// Returns exact authored bytes selected for this direction.
	pub fn bytes(&self) -> &[u8] {
		&self.bytes
	}

	/// Returns the forward risk or the destructive classification of a reversal.
	pub fn safety(&self) -> MigrationSafety {
		self.safety
	}
}

/// A pure plan bound to one owner and the complete history snapshot it reviewed.
///
/// This is not an execution authorization token. Before applying it, a future
/// executor must hold the migration lock and revalidate current durable state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationPlan {
	direction: MigrationDirection,
	scope: MigrationScope,
	release: ReleaseVersion,
	baseline: MigrationHistory,
	steps: Vec<MigrationStep>,
}

impl MigrationPlan {
	/// Returns whether the plan applies assets or reverses the latest one.
	pub fn direction(&self) -> MigrationDirection {
		self.direction
	}

	/// Returns the mandatory ledger owner of every planned operation.
	pub fn scope(&self) -> &MigrationScope {
		&self.scope
	}

	/// Returns the release after success, retaining the installed version on rollback.
	pub fn release(&self) -> &ReleaseVersion {
		&self.release
	}

	/// Returns the exact complete snapshot against which the plan was validated.
	pub fn baseline(&self) -> &MigrationHistory {
		&self.baseline
	}

	/// Returns ordered immutable operations, without claiming any have completed.
	pub fn steps(&self) -> &[MigrationStep] {
		&self.steps
	}
}
