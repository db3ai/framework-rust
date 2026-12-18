//! Observable migration safety behavior without a database or external provider.

mod schema;

use super::{
	HistoryEntry, HistoryStatus, Migration, MigrationDirection, MigrationError, MigrationHistory,
	MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet, ReleaseVersion,
};

/// Creates the canonical owner used by most planning examples.
fn scope() -> MigrationScope {
	MigrationScope::new("crm/reports").unwrap()
}

/// Creates one additive asset with an authored reversal and stable timestamp ID.
fn asset(sequence: u8) -> Migration {
	Migration::new(
		format!("2026110900{sequence:02}00_change"),
		format!("CREATE TABLE reports_{sequence} (id INT)"),
		Some(format!("DROP TABLE reports_{sequence}").into_bytes()),
		MigrationSafety::Additive,
	)
	.unwrap()
}

/// Supplies a trusted package collection independently from the history snapshot.
fn source(assets: Vec<Migration>) -> MigrationSet {
	MigrationSet::new(scope(), ReleaseVersion::new(1, 2, 0), assets).unwrap()
}

/// Reads the immutable asset identity into a test ledger row.
fn entry(asset: &Migration, status: HistoryStatus) -> HistoryEntry {
	HistoryEntry {
		id: asset.id().into(),
		checksum: asset.checksum().into(),
		status,
	}
}

/// Creates a history snapshot whose release identity matches the package fixture.
fn history(entries: Vec<HistoryEntry>) -> MigrationHistory {
	MigrationHistory::new(scope(), Some(ReleaseVersion::new(1, 2, 0)), entries)
}

/// Grants only destructive execution, keeping ordinary unsafe changes separate.
fn destructive() -> MigrationPolicy {
	MigrationPolicy {
		allow_destructive: true,
		..Default::default()
	}
}

/// Preserves explicit app scope and rejects ambiguous or traversal-like paths.
#[test]
fn owner_scope_is_canonical_and_never_flattened() {
	let child = MigrationScope::new("crm/reports").unwrap();
	let root = MigrationScope::new("crm_reports").unwrap();
	assert_ne!(child, root);
	assert_eq!(child.owner(), "crm/reports");
	assert_eq!(child.ledger_table(), "db3_app_migrations");
	for invalid in [
		"",
		"/crm",
		"crm/",
		"crm//reports",
		"Crm",
		"crm__reports",
		"crm_",
		"../crm",
	] {
		assert_eq!(
			MigrationScope::new(invalid),
			Err(MigrationError::InvalidScope)
		);
	}
	assert!(MigrationScope::new("a".repeat(41)).is_err());
}

/// Uses numeric release ordering and rejects noncanonical or unstable versions.
#[test]
fn release_versions_are_stable_and_numerically_ordered() {
	assert!("1.10.0".parse::<ReleaseVersion>().unwrap() > "1.9.9".parse().unwrap());
	assert_eq!(
		"0.0.1".parse::<ReleaseVersion>().unwrap().to_string(),
		"0.0.1"
	);
	for invalid in [
		"1.0",
		"1.0.0.1",
		"01.0.0",
		"+1.0.0",
		"1.0.0-beta",
		"1.0.0+build",
		" 1.0.0",
		"1..0",
	] {
		assert_eq!(
			invalid.parse::<ReleaseVersion>(),
			Err(MigrationError::InvalidRelease)
		);
	}
}

/// Requires sortable path-free IDs and actual bytes for every declared direction.
#[test]
fn assets_reject_invalid_identifiers_and_empty_payloads() {
	for id in [
		"change",
		"20261109000100_",
		"20261109000100_../change",
		"20261109000100_Change",
	] {
		assert!(matches!(
			Migration::new(id, b"up".to_vec(), None, MigrationSafety::Additive),
			Err(MigrationError::InvalidId(_))
		));
	}
	assert!(matches!(
		Migration::new(asset(1).id(), Vec::new(), None, MigrationSafety::Additive),
		Err(MigrationError::EmptyAsset(_))
	));
	assert!(matches!(
		Migration::new(
			asset(1).id(),
			b"up".to_vec(),
			Some(Vec::new()),
			MigrationSafety::Additive
		),
		Err(MigrationError::EmptyAsset(_))
	));
}

/// Hashes actual bytes and metadata with unambiguous up/down boundaries.
#[test]
fn checksum_commits_to_both_payloads_identity_and_risk() {
	let id = "20261109000100_change";
	let first = Migration::new(
		id,
		b"a".to_vec(),
		Some(b"bc".to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	let second = Migration::new(
		id,
		b"ab".to_vec(),
		Some(b"c".to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	let no_down = Migration::new(id, b"a".to_vec(), None, MigrationSafety::Additive).unwrap();
	let risk = Migration::new(
		id,
		b"a".to_vec(),
		Some(b"bc".to_vec()),
		MigrationSafety::Unsafe,
	)
	.unwrap();
	let renamed = Migration::new(
		"20261109000200_change",
		b"a".to_vec(),
		Some(b"bc".to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	let repeated = Migration::new(
		id,
		b"a".to_vec(),
		Some(b"bc".to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	assert_eq!(first.checksum(), repeated.checksum());
	assert_eq!(first.checksum().len(), 64);
	for changed in [second, no_down, risk, renamed] {
		assert_ne!(first.checksum(), changed.checksum());
	}
}

/// Refuses duplicate or reordered source without silently sorting a package.
#[test]
fn package_assets_must_be_unique_and_in_declared_order() {
	assert!(matches!(
		MigrationSet::new(
			scope(),
			ReleaseVersion::new(1, 0, 0),
			vec![asset(1), asset(1)]
		),
		Err(MigrationError::DuplicateId(_))
	));
	assert!(matches!(
		MigrationSet::new(
			scope(),
			ReleaseVersion::new(1, 0, 0),
			vec![asset(2), asset(1)]
		),
		Err(MigrationError::AssetOrder(_))
	));
}

/// Plans only the unapplied suffix and preserves exact bytes and reviewed baseline.
#[test]
fn install_returns_ordered_pending_steps_without_mutating_history() {
	let package = source(vec![asset(1), asset(2), asset(3)]);
	let stored = history(vec![entry(&asset(1), HistoryStatus::Applied)]);
	let plan = package
		.plan_install(&stored, MigrationPolicy::default())
		.unwrap();
	assert_eq!(plan.direction(), MigrationDirection::Up);
	assert_eq!(plan.scope(), &scope());
	assert_eq!(plan.release().to_string(), "1.2.0");
	assert_eq!(plan.baseline(), &stored);
	assert_eq!(
		plan.steps()
			.iter()
			.map(|step| step.id())
			.collect::<Vec<_>>(),
		vec![asset(2).id(), asset(3).id()]
	);
	assert_eq!(plan.steps()[0].bytes(), asset(2).up());
	assert_eq!(stored.entries().len(), 1);
	assert_eq!(stored.entries()[0].status, HistoryStatus::Applied);
}

/// Distinguishes a new installation, no schema work, and a later metadata-only release.
#[test]
fn initial_and_empty_install_plans_do_not_claim_execution() {
	let package = source(vec![asset(1)]);
	let never_installed = MigrationHistory::empty(scope());
	assert_eq!(
		package
			.plan_install(&never_installed, MigrationPolicy::default())
			.unwrap()
			.steps()
			.len(),
		1
	);
	let stored = history(vec![entry(&asset(1), HistoryStatus::Applied)]);
	assert!(package
		.plan_install(&stored, MigrationPolicy::default())
		.unwrap()
		.steps()
		.is_empty());
	let metadata_only =
		MigrationSet::new(scope(), ReleaseVersion::new(2, 0, 0), vec![asset(1)]).unwrap();
	let plan = metadata_only
		.plan_install(&stored, MigrationPolicy::default())
		.unwrap();
	assert!(plan.steps().is_empty());
	assert_eq!(plan.release().to_string(), "2.0.0");
	assert_eq!(stored.release().unwrap().to_string(), "1.2.0");
}

/// Rejects a valid checksum from another app rather than adopting its history.
#[test]
fn history_is_isolated_by_owner_even_for_identical_assets() {
	let package = source(vec![asset(1)]);
	let other = MigrationHistory::new(
		MigrationScope::new("crm_reports").unwrap(),
		Some(ReleaseVersion::new(1, 2, 0)),
		vec![entry(&asset(1), HistoryStatus::Applied)],
	);
	assert_eq!(
		package.plan_install(&other, MigrationPolicy::default()),
		Err(MigrationError::ScopeMismatch)
	);
}

/// Detects missing, unknown, reordered and duplicate ledger identities before planning.
#[test]
fn history_must_cover_the_complete_ordered_source_prefix() {
	let package = source(vec![asset(1), asset(2), asset(3)]);
	for rows in [
		vec![entry(&asset(2), HistoryStatus::Applied)],
		vec![
			entry(&asset(1), HistoryStatus::Applied),
			entry(&asset(1), HistoryStatus::Applied),
		],
		vec![
			entry(&asset(2), HistoryStatus::Applied),
			entry(&asset(1), HistoryStatus::Applied),
		],
		vec![
			entry(&asset(1), HistoryStatus::Applied),
			entry(&asset(4), HistoryStatus::Applied),
		],
	] {
		assert!(matches!(
			package.plan_install(&history(rows), MigrationPolicy::default()),
			Err(MigrationError::HistoryMismatch(_))
		));
	}
	let deleted_source = source(vec![asset(1)]);
	assert!(matches!(
		deleted_source.plan_install(
			&history(vec![
				entry(&asset(1), HistoryStatus::Applied),
				entry(&asset(2), HistoryStatus::Applied)
			]),
			MigrationPolicy::default()
		),
		Err(MigrationError::HistoryMismatch(_))
	));
}

/// Refuses modified up/down content and malformed ledger checksums.
#[test]
fn immutable_history_rejects_changed_content_and_corrupt_checksums() {
	let original = asset(1);
	let package = source(vec![original.clone()]);
	for checksum in [
		"".into(),
		"0".repeat(64),
		original.checksum().to_uppercase(),
	] {
		let mut row = entry(&original, HistoryStatus::Applied);
		row.checksum = checksum;
		assert!(matches!(
			package.plan_install(&history(vec![row]), MigrationPolicy::default()),
			Err(MigrationError::ChecksumMismatch(_))
		));
	}
	let stored = history(vec![entry(&original, HistoryStatus::Applied)]);
	for changed in [
		Migration::new(
			original.id(),
			b"edited up".to_vec(),
			original.down().map(Vec::from),
			original.safety(),
		)
		.unwrap(),
		Migration::new(
			original.id(),
			original.up().to_vec(),
			Some(b"edited down".to_vec()),
			original.safety(),
		)
		.unwrap(),
	] {
		assert!(matches!(
			source(vec![changed]).plan_install(&stored, MigrationPolicy::default()),
			Err(MigrationError::ChecksumMismatch(_))
		));
	}
}

/// Blocks failed or interrupted DDL attempts instead of assuming rollback or retry is safe.
#[test]
fn incomplete_history_requires_an_explicit_repair_workflow() {
	let package = source(vec![asset(1), asset(2)]);
	for status in [HistoryStatus::Pending, HistoryStatus::Failed] {
		let stored = history(vec![entry(&asset(1), status)]);
		assert!(matches!(
			package.plan_install(&stored, MigrationPolicy::default()),
			Err(MigrationError::IncompleteHistory(_))
		));
		assert!(matches!(
			package.plan_rollback(&stored, destructive()),
			Err(MigrationError::IncompleteHistory(_))
		));
	}
}

/// Refuses packages older than the retained installed release, including empty schemas.
#[test]
fn release_downgrades_and_missing_release_metadata_are_rejected() {
	let package = source(Vec::new());
	let newer = MigrationHistory::new(scope(), Some(ReleaseVersion::new(1, 10, 0)), Vec::new());
	assert_eq!(
		package.plan_install(&newer, MigrationPolicy::default()),
		Err(MigrationError::VersionDowngrade)
	);
	let missing = MigrationHistory::new(
		scope(),
		None,
		vec![entry(&asset(1), HistoryStatus::Applied)],
	);
	assert_eq!(
		source(vec![asset(1)]).plan_install(&missing, MigrationPolicy::default()),
		Err(MigrationError::InvalidHistory)
	);
}

/// Requires a specific policy grant for every new unsafe or destructive up step.
#[test]
fn forward_risks_are_explicit_and_do_not_authorize_each_other() {
	for (safety, allowed) in [
		(
			MigrationSafety::Unsafe,
			MigrationPolicy {
				allow_unsafe: true,
				allow_destructive: false,
			},
		),
		(MigrationSafety::Destructive, destructive()),
	] {
		let migration =
			Migration::new(asset(1).id(), b"reviewed operation".to_vec(), None, safety).unwrap();
		let package = source(vec![migration]);
		let stored = MigrationHistory::empty(scope());
		assert!(matches!(
			package.plan_install(&stored, MigrationPolicy::default()),
			Err(MigrationError::UnsafeMigration(_))
		));
		assert_eq!(
			package.plan_install(&stored, allowed).unwrap().steps()[0].safety(),
			safety
		);
		let wrong_grant = MigrationPolicy {
			allow_unsafe: !allowed.allow_unsafe,
			allow_destructive: !allowed.allow_destructive,
		};
		assert!(matches!(
			package.plan_install(&stored, wrong_grant),
			Err(MigrationError::UnsafeMigration(_))
		));
	}
}

/// Reverses exactly the latest applied migration and preserves immutable release history.
#[test]
fn rollback_requires_permission_and_returns_one_authored_reversal() {
	let package = source(vec![asset(1), asset(2), asset(3)]);
	let stored = history(vec![
		entry(&asset(1), HistoryStatus::Applied),
		entry(&asset(2), HistoryStatus::Applied),
	]);
	assert_eq!(
		package.plan_rollback(&stored, MigrationPolicy::default()),
		Err(MigrationError::DestructiveRollback)
	);
	let plan = package.plan_rollback(&stored, destructive()).unwrap();
	assert_eq!(plan.direction(), MigrationDirection::Down);
	assert_eq!(plan.steps().len(), 1);
	assert_eq!(plan.steps()[0].id(), asset(2).id());
	assert_eq!(plan.steps()[0].checksum(), asset(2).checksum());
	assert_eq!(plan.steps()[0].bytes(), asset(2).down().unwrap());
	assert_eq!(plan.steps()[0].safety(), MigrationSafety::Destructive);
	assert_eq!(plan.baseline(), &stored);
	assert_eq!(plan.release(), &stored.release().unwrap());
}

/// Never invents reverse SQL or permits a late down asset to change known history.
#[test]
fn rollback_has_no_automatic_or_late_authored_reversal() {
	let original = Migration::new(
		asset(1).id(),
		b"create something".to_vec(),
		None,
		MigrationSafety::Additive,
	)
	.unwrap();
	let stored = history(vec![entry(&original, HistoryStatus::Applied)]);
	assert!(matches!(
		source(vec![original.clone()]).plan_rollback(&stored, destructive()),
		Err(MigrationError::MissingReversal(_))
	));
	let late = Migration::new(
		original.id(),
		original.up().to_vec(),
		Some(b"delete something".to_vec()),
		original.safety(),
	)
	.unwrap();
	assert!(matches!(
		source(vec![late]).plan_rollback(&stored, destructive()),
		Err(MigrationError::ChecksumMismatch(_))
	));
	assert_eq!(
		source(vec![asset(1)]).plan_rollback(&MigrationHistory::empty(scope()), destructive()),
		Err(MigrationError::NothingToRollback)
	);
}

/// An impossible rollback record cannot authorize reinstall or reversal of an earlier asset.
#[test]
fn rolled_back_history_requires_an_immutable_authored_reversal() {
	let irreversible = Migration::new(
		asset(2).id(),
		b"CREATE TABLE irreversible_data (id INT)".to_vec(),
		None,
		MigrationSafety::Additive,
	)
	.unwrap();
	let stored = history(vec![
		entry(&asset(1), HistoryStatus::Applied),
		entry(&irreversible, HistoryStatus::RolledBack),
	]);
	let package = source(vec![asset(1), irreversible, asset(3)]);
	assert_eq!(
		package.plan_install(&stored, MigrationPolicy::default()),
		Err(MigrationError::InvalidHistory)
	);
	assert_eq!(
		package.plan_rollback(&stored, destructive()),
		Err(MigrationError::InvalidHistory)
	);
}

/// Retains reversed fingerprints, replays their up assets, and refuses edited history.
#[test]
fn rolled_back_suffix_stays_immutable_and_can_be_reinstalled() {
	let package = source(vec![asset(1), asset(2), asset(3)]);
	let stored = history(vec![
		entry(&asset(1), HistoryStatus::Applied),
		entry(&asset(2), HistoryStatus::RolledBack),
	]);
	let install = package
		.plan_install(&stored, MigrationPolicy::default())
		.unwrap();
	assert_eq!(
		install
			.steps()
			.iter()
			.map(|step| step.id())
			.collect::<Vec<_>>(),
		vec![asset(2).id(), asset(3).id()]
	);
	assert_eq!(
		package
			.plan_rollback(&stored, destructive())
			.unwrap()
			.steps()[0]
			.id(),
		asset(1).id()
	);
	let edited = Migration::new(
		asset(2).id(),
		b"edited after rollback".to_vec(),
		asset(2).down().map(Vec::from),
		MigrationSafety::Additive,
	)
	.unwrap();
	assert!(matches!(
		source(vec![asset(1), edited, asset(3)]).plan_install(&stored, MigrationPolicy::default()),
		Err(MigrationError::ChecksumMismatch(_))
	));
	let invalid = history(vec![
		entry(&asset(1), HistoryStatus::RolledBack),
		entry(&asset(2), HistoryStatus::Applied),
	]);
	assert_eq!(
		package.plan_install(&invalid, MigrationPolicy::default()),
		Err(MigrationError::InvalidHistory)
	);
}
