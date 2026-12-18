//! Portable cases for read-only model projections.

use std::{collections::BTreeMap, path::PathBuf};

use serde::Deserialize;
use serde_json::Value as JsonValue;

use crate::db::{
	fields::{DbRow, DbValue, FieldDefault, PasswordField, StringField, TimestampField, UlidField},
	Field, Model, ModelProjectionOptions, Projection, ProjectionField, Value,
};

#[derive(Deserialize)]
struct Fixture {
	version: u32,
	rows: Vec<BTreeMap<String, Option<String>>>,
	display: Vec<JsonValue>,
}

/// Verifies aliases, create-only defaults, null handling and hidden fields using the same fixtures as TypeScript.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR for the shared projection fixture"]
async fn shared_database_projections() -> Result<(), Box<dyn std::error::Error>> {
	let path =
		PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?).join("fixtures/projections-v1.json");
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	let source = Model::new(
		"joined_projection_sources",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(120)),
			Field::new("createdAt", TimestampField::default().precision(3)).column("created_at"),
			Field::new("privateCode", StringField::new(120))
				.column("private_code")
				.hidden(),
		],
	)?;
	let accounts = Model::new(
		"joined_projection_accounts",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("name", StringField::new(120)),
			Field::new("password", PasswordField::default()),
			Field::new("notes", StringField::new(120)),
		],
	)?;
	let mut fields = ModelProjectionOptions {
		aliases: BTreeMap::from([("title", "joined_title"), ("createdAt", "joined_at")]),
		..Default::default()
	}
	.fields(&source);
	fields.extend(
		ModelProjectionOptions {
			fields: Some(&["name", "password", "notes"]),
			except: &["notes"],
			prefix: "author",
			aliases: BTreeMap::from([("name", "author_name"), ("password", "author_password")]),
			defaults: BTreeMap::from([(
				"name",
				FieldDefault::Value(Value::Text("Unknown".into())),
			)]),
		}
		.fields(&accounts),
	);
	fields.push(
		ProjectionField::from_model(&source, "id")?
			.named("unselectedId")
			.alias("unselected_id"),
	);
	let projection = Projection::new(fields)?;
	let rows = fixture
		.rows
		.into_iter()
		.map(|row| {
			row.into_iter()
				.map(|(name, value)| (name, value.map_or(DbValue::Null, DbValue::Text)))
				.collect::<DbRow>()
		})
		.collect::<Vec<_>>();
	let rows = projection.from_rows(&rows).await?;
	let displayed = rows
		.iter()
		.map(|row| serde_json::to_value(row))
		.collect::<Result<Vec<_>, _>>()?;
	assert_eq!(displayed, fixture.display);
	let first = rows[0].app_data();
	assert!(matches!(first["createdAt"], Value::Timestamp(_)));
	assert!(!first.contains_key("privateCode"));
	Ok(())
}
