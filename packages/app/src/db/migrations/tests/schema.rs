//! Pure deterministic schema collection, portable validation, and fail-closed change classification.

use crate::db::fields::{JsonField, StringField, UlidField};
use crate::db::migrations::{
	MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet, ReleaseVersion, SchemaChange,
	SchemaColumn, SchemaError, SchemaPlan, SchemaSnapshot,
};
use crate::db::{Field, Model};
use std::sync::Arc;

/// Declares actual framework fields so collection exercises their concrete schema contributions.
fn model(table: &str) -> Arc<Model> {
	Model::new(
		table,
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(80)),
			Field::new("payload", JsonField::default()),
		],
	)
	.unwrap()
}
/// Supplies an inert optional scalar column for safe-add and risk fixtures.
fn column(name: &str) -> SchemaColumn {
	SchemaColumn {
		name: name.into(),
		sql_type: "varchar(120)".into(),
		nullable: true,
		primary: false,
		unique: false,
		auto_increment: false,
		default: None,
		comment: None,
	}
}

/// A model that reuses retired storage under a case alias prevents cleanup.
#[test]
fn retirement_cannot_drop_live_case_alias() {
	let before = SchemaSnapshot::from_models(&[model("reviews")]).unwrap();
	let mut after = before.clone();
	after
		.tables
		.get_mut("reviews")
		.unwrap()
		.columns
		.remove("payload");
	let retire = SchemaPlan::retire(&before, &after)
		.unwrap()
		.migration("20261213000010_retire_payload", MigrationPolicy::default())
		.unwrap();
	let set = MigrationSet::new(
		MigrationScope::new("reviews").unwrap(),
		ReleaseVersion::new(1, 0, 0),
		vec![retire],
	)
	.unwrap();
	let mut resumed = SchemaSnapshot::from_models(&[model("Reviews")]).unwrap();
	let table = resumed.tables.get_mut("Reviews").unwrap();
	let mut payload = table.columns.remove("payload").unwrap();
	payload.name = "Payload".into();
	table.columns.insert(payload.name.clone(), payload);
	assert!(matches!(
		SchemaPlan::drop_retired(&resumed, &set),
		Err(SchemaError::Invalid(
			"the current models still require retired storage"
		))
	));
}

/// Sorted portable data hashes deterministically while JSON retains MariaDB's validation alias.
#[test]
fn collection_is_order_independent_and_preserves_json_constraints() {
	let first = model("first");
	let second = model("second");
	let forward = SchemaSnapshot::from_models(&[Arc::clone(&first), Arc::clone(&second)]).unwrap();
	let reverse = SchemaSnapshot::from_models(&[second, first]).unwrap();
	assert_eq!(forward.hash().unwrap(), reverse.hash().unwrap());
	assert_eq!(forward.tables["first"].columns["payload"].sql_type, "json");
	let restored: SchemaSnapshot =
		serde_json::from_str(&serde_json::to_string(&forward).unwrap()).unwrap();
	assert_eq!(restored, forward);
	let plan = SchemaPlan::between(&SchemaSnapshot::default(), &restored).unwrap();
	assert!(
		plan.render_sql(MigrationPolicy::default())
			.unwrap()
			.contains("`payload` json")
	);
	assert_eq!(
		plan.migration("20261110000100_initial", MigrationPolicy::default())
			.unwrap()
			.down(),
		None
	);
}

/// A single blocked existing-data change prevents rendering unrelated additive work.
#[test]
fn existing_data_risks_block_the_entire_automatic_plan() {
	let previous = SchemaSnapshot::from_models(&[model("notes")]).unwrap();
	let mut desired = previous.clone();
	desired
		.tables
		.get_mut("notes")
		.unwrap()
		.columns
		.insert("extra".into(), column("extra"));
	desired
		.tables
		.get_mut("notes")
		.unwrap()
		.columns
		.get_mut("title")
		.unwrap()
		.nullable = false;
	let plan = SchemaPlan::between(&previous, &desired).unwrap();
	assert_eq!(plan.safe_changes.len(), 1);
	assert!(matches!(
		plan.render_sql(MigrationPolicy {
			allow_unsafe: true,
			allow_destructive: true
		}),
		Err(SchemaError::Blocked(_))
	));
	let mut desired = previous.clone();
	desired
		.tables
		.get_mut("notes")
		.unwrap()
		.columns
		.get_mut("title")
		.unwrap()
		.sql_type = "varchar(160)".into();
	assert!(
		SchemaPlan::between(&previous, &desired)
			.unwrap()
			.blocked_changes
			.is_empty()
	);
	desired
		.tables
		.get_mut("notes")
		.unwrap()
		.columns
		.get_mut("title")
		.unwrap()
		.unique = true;
	assert!(
		!SchemaPlan::between(&previous, &desired)
			.unwrap()
			.blocked_changes
			.is_empty()
	);
}

/// Only explicit removals are promotable, and frozen migration safety retains destructive intent.
#[test]
fn destructive_removals_require_their_own_explicit_policy() {
	let previous = SchemaSnapshot::from_models(&[model("notes")]).unwrap();
	let mut desired = previous.clone();
	desired
		.tables
		.get_mut("notes")
		.unwrap()
		.columns
		.remove("payload");
	let plan = SchemaPlan::between(&previous, &desired).unwrap();
	assert!(matches!(
		plan.render_sql(MigrationPolicy::default()),
		Err(SchemaError::Blocked(_))
	));
	let policy = MigrationPolicy {
		allow_destructive: true,
		..Default::default()
	};
	assert_eq!(
		plan.render_sql(policy).unwrap(),
		"ALTER TABLE `notes` DROP COLUMN `payload`;\n"
	);
	let frozen = plan
		.migration("20261110000200_remove_payload", policy)
		.unwrap();
	assert_eq!(frozen.safety(), MigrationSafety::Destructive);
	assert!(frozen.down().is_none());
}

/// Portable plan data is validated again and cannot inject identifiers or hide destructive work.
#[test]
fn manually_changed_portable_plan_cannot_bypass_validation() {
	let snapshot = SchemaSnapshot::from_models(&[model("notes")]).unwrap();
	let mut plan = SchemaPlan::between(&snapshot, &snapshot).unwrap();
	plan.safe_changes.push(SchemaChange::DropTable {
		table: "notes".into(),
	});
	assert!(plan.render_sql(MigrationPolicy::default()).is_err());
	plan.safe_changes = vec![SchemaChange::AddColumn {
		table: "notes` ; DROP TABLE users; --".into(),
		column: column("extra"),
	}];
	assert!(plan.render_sql(MigrationPolicy::default()).is_err());
	let mut unsafe_column = column("extra");
	unsafe_column.sql_type = "varchar(120) DEFAULT NULL; DROP TABLE users".into();
	plan.safe_changes = vec![SchemaChange::AddColumn {
		table: "notes".into(),
		column: unsafe_column,
	}];
	assert!(plan.render_sql(MigrationPolicy::default()).is_err());
}
