//! Ledger snapshots supplied to the pure migration planner.

use super::{MigrationScope, ReleaseVersion};

/// Durable progress recorded by an executor for one immutable migration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryStatus {
	/// Forward execution completed and the schema is currently applied.
	Applied,
	/// An explicit reversal completed; immutable identity is retained for reinstall.
	RolledBack,
	/// Execution began but has no confirmed completion and requires investigation.
	Pending,
	/// An execution attempt failed and requires an explicit repair operation.
	Failed,
}

/// Stored ledger row read under a single app owner.
///
/// Fields intentionally accept untrusted storage values. The planner validates
/// every row against the complete asset sequence before returning any steps.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryEntry {
	/// The migration identifier originally recorded by the executor.
	pub id: String,
	/// Lowercase SHA-256 of the immutable source originally installed.
	pub checksum: String,
	/// Confirmed progress state, including incomplete/failed attempts.
	pub status: HistoryStatus,
}

/// Complete ordered ledger snapshot and highest installed release for one owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationHistory {
	scope: MigrationScope,
	release: Option<ReleaseVersion>,
	entries: Vec<HistoryEntry>,
}

impl MigrationHistory {
	/// Creates a snapshot for a never-installed owner with no ledger entries.
	pub fn empty(scope: MigrationScope) -> Self {
		Self::new(scope, None, Vec::new())
	}

	/// Captures all history, including rolled-back fingerprints, without filtering.
	///
	/// The source adapter must preserve order and must not omit failed entries.
	/// Release metadata remains present across uninstall and explicit rollback.
	pub fn new(
		scope: MigrationScope,
		release: Option<ReleaseVersion>,
		entries: Vec<HistoryEntry>,
	) -> Self {
		Self {
			scope,
			release,
			entries,
		}
	}

	/// Returns the owner discriminator used to obtain every stored row.
	pub fn scope(&self) -> &MigrationScope {
		&self.scope
	}

	/// Returns the highest installed package release, retained after uninstall.
	pub fn release(&self) -> Option<ReleaseVersion> {
		self.release
	}

	/// Returns every known migration fingerprint in ascending migration order.
	pub fn entries(&self) -> &[HistoryEntry] {
		&self.entries
	}
}
