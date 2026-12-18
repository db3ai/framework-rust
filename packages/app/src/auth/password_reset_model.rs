//! Application fields for the recovery proofs issued by Auth.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::{MySql, Transaction};

use super::{Auth, AuthError, Identity, auth_record_write_error, digest};
use crate::db::fields::{
	EmailField, Generation, StringField, TimestampAuto, TimestampField, UlidField,
};
use crate::db::{ActiveRecord, DbError, Field, Model, Value};

/// A recovery proof record composed from application fields and Auth-owned identity fields.
#[derive(Clone)]
pub struct PasswordResetModel {
	records: Arc<Model>,
}

impl PasswordResetModel {
	/// Defines the recovery fields for the relation selected in the app's Auth migrations.
	pub fn define(
		table: impl Into<String>,
		additional_fields: Vec<Field>,
	) -> Result<Self, DbError> {
		let mut fields = vec![
			Field::new("id", UlidField::default().generated(Generation::None)),
			Field::new("userId", UlidField::default().generated(Generation::None))
				.column("user_id")
				.required(),
			Field::new("email", EmailField::default()).required(),
			Field::new("tokenHash", StringField::new(64))
				.column("token_hash")
				.required()
				.hidden(),
			Field::new("expiresAt", TimestampField::default().precision(3))
				.column("expires_at")
				.required(),
			Field::new("usedAt", TimestampField::default().precision(3)).column("used_at"),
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

	/// Returns the record model for attaching app behavior and declaring extra columns.
	pub fn records(&self) -> &Arc<Model> {
		&self.records
	}
}

impl Auth {
	/// Selects the model for proofs issued on the configured password reset relation.
	pub fn with_password_reset_model(mut self, model: PasswordResetModel) -> Result<Self, DbError> {
		if model.records().table() != self.tables.password_resets {
			return Err(DbError::Definition(
				"password reset model must use the configured Auth table".into(),
			));
		}
		self.password_reset_records = Some(model);
		Ok(self)
	}

	/// Loads a proof record within the host-authorized account and recovery address.
	pub async fn password_reset_record(
		&self,
		user: &Identity,
		token: &str,
	) -> Result<Option<ActiveRecord>, DbError> {
		let model = self.password_reset_records.as_ref().ok_or_else(|| {
			DbError::Definition("no application password reset model is configured".into())
		})?;
		if token.is_empty() || token.len() > 4096 {
			return Ok(None);
		}
		model
			.records()
			.query(&self.database)
			.where_eq("tokenHash", Value::Text(digest(token)))?
			.where_eq("userId", Value::Text(user.id.clone()))?
			.where_eq("email", Value::Text(user.email.clone()))?
			.first()
			.await
	}

	/// Saves app fields on the caller's locked transaction together with the proof.
	pub(super) async fn insert_modeled_password_reset(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		model: &PasswordResetModel,
		user: &Identity,
		hash: &str,
		deadline: DateTime<Utc>,
	) -> Result<(), AuthError> {
		let mut record = model.records().create(&self.database);
		let id = ulid::Ulid::new().to_string();
		let bindings = [
			("id", Value::Text(id)),
			("userId", Value::Text(user.id.clone())),
			("email", Value::Text(user.email.clone())),
			("tokenHash", Value::Text(hash.into())),
			(
				"expiresAt",
				Value::Timestamp(deadline.to_rfc3339_opts(SecondsFormat::Millis, true)),
			),
		];
		for (name, value) in &bindings {
			record
				.set(name, value.clone())
				.map_err(auth_record_write_error)?;
		}
		record
			.insert_on(transaction)
			.await
			.map_err(auth_record_write_error)?;
		for (name, value) in &bindings {
			if record.get(name).map_err(auth_record_write_error)? != Some(value) {
				return Err(AuthError::InvalidInput);
			}
		}
		if record.get("usedAt").map_err(auth_record_write_error)? != Some(&Value::Null) {
			return Err(AuthError::InvalidInput);
		}
		Ok(())
	}
}
