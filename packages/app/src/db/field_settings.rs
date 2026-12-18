//! Model metadata for the Cloud Database view, stored in the application's database.

use std::collections::BTreeMap;

use serde::Serialize;
use sqlx::{MySql, MySqlConnection, QueryBuilder};

use super::{DbError, Model};

/// The portable application table owned jointly by model migrations and the Cloud editor.
pub const FIELD_SETTINGS_TABLE: &str = "db3_tables";

/// Column controls recognized by Cloud. Generic fields let the database editor infer the type.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FieldSettingKind {
	Text,
	LongText,
	Number,
	Boolean,
	Datetime,
	Choice { choices: Vec<String> },
	Email,
	Url,
	Link { link: FieldSettingLink },
	Json,
}

/// The declared target of a relation in the app's database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FieldSettingLink {
	pub table: String,
}

/// Public schema presentation for one physical column.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FieldSetting {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub label: Option<String>,
	#[serde(flatten)]
	pub kind: Option<FieldSettingKind>,
}

impl FieldSetting {
	/// Returns presentation for a typed column without an override label.
	pub fn typed(kind: FieldSettingKind) -> Self {
		Self {
			kind: Some(kind),
			..Self::default()
		}
	}
}

/// Describes table rows and columns using their physical database names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TableFieldSettings {
	#[serde(skip_serializing_if = "Vec::is_empty")]
	pub display: Vec<String>,
	pub fields: BTreeMap<String, FieldSetting>,
}

/// Collects presentation from the model and its owning fields without reading application rows.
pub fn collect_field_settings(model: &Model) -> TableFieldSettings {
	let fields: BTreeMap<_, _> = model
		.fields()
		.iter()
		.zip(model.schemas())
		.filter_map(|(field, schema)| {
			let mut setting = field.definition().field_settings(schema)?;
			if let Some(label) = field
				.display_label()
				.map(str::trim)
				.filter(|label| !label.is_empty())
			{
				setting.label = Some(label.to_owned());
			}
			Some((field.column.clone(), setting))
		})
		.collect();
	let display = model
		.label_fields()
		.iter()
		.filter_map(|name| model.field(name).ok())
		.filter(|field| fields.contains_key(&field.column))
		.take(5)
		.map(|field| field.column.clone())
		.collect();
	TableFieldSettings { display, fields }
}

/// Publishes model-owned definitions after reviewed migrations, keeping other tables' settings.
pub async fn write_field_settings(
	connection: &mut MySqlConnection,
	models: &[&Model],
) -> Result<usize, DbError> {
	if models.is_empty() {
		return Ok(0);
	}
	let records: Vec<_> = models
		.iter()
		.map(|model| {
			let definition = serde_json::to_string(&collect_field_settings(model))
				.map_err(|_| DbError::Definition("cannot encode database field settings".into()))?;
			Ok::<_, DbError>((model.table(), definition))
		})
		.collect::<Result<_, _>>()?;
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS db3_tables (
			name VARCHAR(64) NOT NULL PRIMARY KEY,
			owner VARCHAR(10) NOT NULL,
			definition LONGTEXT NOT NULL,
			updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		) DEFAULT CHARSET=utf8mb4 ENGINE=InnoDB",
	)
	.execute(&mut *connection)
	.await?;
	let mut query =
		QueryBuilder::<MySql>::new("INSERT INTO db3_tables (name,owner,definition,updated_at) ");
	query.push_values(records, |mut values, (table, definition)| {
		values
			.push_bind(table)
			.push("'code'")
			.push_bind(definition)
			.push("CURRENT_TIMESTAMP");
	});
	query.push(" ON DUPLICATE KEY UPDATE owner=VALUES(owner),definition=VALUES(definition),updated_at=VALUES(updated_at)");
	query.build().execute(connection).await?;
	Ok(models.len())
}
