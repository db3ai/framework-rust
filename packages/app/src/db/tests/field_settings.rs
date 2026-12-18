//! Portable field metadata over real model definitions.

use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::collect_field_settings;
use db3_app::db::fields::{
	BooleanField, ChoiceStringField, DecimalField, EmailField, EncryptedJsonField, IntegerField,
	JsonField, LinkField, PasswordField, StringField, TextField, TimestampField, UlidField,
	UrlField, VectorField,
};
use db3_app::db::{Field, Model};
use db3_app::security::Security;
use serde_json::{Value, json};

/// Verifies concrete field controls, physical column names, label ordering and omission.
#[test]
#[ignore = "requires DB3_CONTRACTS_DIR for the shared fixture"]
fn shared_field_settings() -> Result<(), Box<dyn std::error::Error>> {
	let path =
		PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?).join("fixtures/field-settings-v1.json");
	let expected: Value = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(expected["version"], 1);
	let owners = Model::new_with_label_fields(
		"settings_owners",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("name", StringField::new(120))
				.column("display_name")
				.label("Full name"),
			Field::new("email", EmailField::default()),
			Field::new("password", PasswordField::default()),
			Field::new(
				"opaque",
				EncryptedJsonField::new(Arc::new(Security::new([0; 32]))),
			),
			Field::new("embedding", VectorField::new(3)),
		],
		&["name", "password", "missing", "email"],
	)?;
	let target = Arc::clone(&owners);
	let tasks = Model::new_with_label_fields(
		"settings_tasks",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(120)).label(" Title "),
			Field::new("notes", TextField::default()),
			Field::new("site", UrlField::default()),
			Field::new("done", BooleanField::default()),
			Field::new("count", IntegerField::default()),
			Field::new("price", DecimalField::default()),
			Field::new("dueAt", TimestampField::default()).column("due_at"),
			Field::new("stage", ChoiceStringField::new(["idea", "done"])),
			Field::new("extra", JsonField::default()),
			Field::new("owner", LinkField::new(move || Arc::clone(&target))),
		],
		&[
			"title", "dueAt", "missing", "owner", "stage", "site", "done",
		],
	)?;
	assert_eq!(
		json!({
			"settings_owners": collect_field_settings(&owners),
			"settings_tasks": collect_field_settings(&tasks),
		}),
		expected["models"]
	);
	Ok(())
}
