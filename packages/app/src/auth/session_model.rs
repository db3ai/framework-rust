//! ActiveRecord composition for application-owned bearer session fields.

use std::sync::Arc;

use crate::db::fields::{
	Generation, StringField, TextField, TimestampAuto, TimestampField, UlidField,
};
use crate::db::{ActiveRecord, DbError, Field, Model, Value};

/// A bearer session model with Auth's canonical fields and the application's own fields.
#[derive(Clone)]
pub struct SessionModel {
	records: Arc<Model>,
}

impl SessionModel {
	/// Composes a field model for the session table selected in the app's Auth migrations.
	pub fn define(
		table: impl Into<String>,
		additional_fields: Vec<Field>,
	) -> Result<Self, DbError> {
		let mut fields = vec![
			Field::new("id", UlidField::default().generated(Generation::None)),
			Field::new("userId", UlidField::default().generated(Generation::None))
				.column("user_id")
				.required(),
			Field::new("tokenHash", StringField::new(64))
				.column("token_hash")
				.required()
				.hidden(),
			Field::new("name", StringField::new(120)),
			Field::new("ipAddress", StringField::new(45)).column("ip_address"),
			Field::new("userAgent", TextField::default())
				.column("user_agent")
				.hidden(),
			Field::new("browser", StringField::new(64)),
			Field::new("operatingSystem", StringField::new(64)).column("operating_system"),
			Field::new("device", StringField::new(120)),
			Field::new("location", StringField::new(160)),
			Field::new("expiresAt", TimestampField::default().precision(3)).column("expires_at"),
			Field::new("lastUsedAt", TimestampField::default().precision(3)).column("last_used_at"),
			Field::new("revokedAt", TimestampField::default().precision(3)).column("revoked_at"),
			Field::new(
				"createdAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Create),
			)
			.column("created_at"),
		];
		fields.extend(additional_fields);
		Ok(Self {
			records: Model::new(table, "id", fields)?,
		})
	}

	/// Returns the record model for trusted behaviors and application field definitions.
	pub fn records(&self) -> &Arc<Model> {
		&self.records
	}
}

/// Ensures application behavior preserves the account and credential bound to the session.
pub(super) fn check_session_binding(
	record: &ActiveRecord,
	id: &str,
	user_id: &str,
	digest: &str,
) -> Result<(), DbError> {
	for (name, expected) in [("id", id), ("userId", user_id), ("tokenHash", digest)] {
		if !matches!(record.get(name)?, Some(Value::Text(value)) if value == expected) {
			return Err(DbError::Definition(
				"session behavior changed the Auth binding".into(),
			));
		}
	}
	Ok(())
}
