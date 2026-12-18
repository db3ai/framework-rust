//! Application-composed second-factor records within Auth's account transactions.

use std::sync::Arc;

use chrono::{SecondsFormat, Utc};
use sqlx::mysql::MySqlConnection;

use super::two_factor::Factor;
use super::{Auth, AuthError, Identity, auth_record_write_error};
use crate::db::fields::{
	BooleanField, Generation, IntegerField, JsonField, TextField, TimestampField, UlidField,
};
use crate::db::{ActiveRecord, DbError, Field, Model, Value};

/// A factor model with application fields around the native Auth enrollment state.
#[derive(Clone)]
pub struct TwoFactorModel {
	records: Arc<Model>,
}

impl TwoFactorModel {
	/// Defines the app's fields without transferring ownership of secret or challenge state.
	pub fn define(
		table: impl Into<String>,
		additional_fields: Vec<Field>,
	) -> Result<Self, DbError> {
		let mut fields = vec![
			Field::new(
				"id",
				UlidField::default()
					.generated(Generation::None)
					.primary(false)
					.required(false),
			)
			.column("factor_id"),
			Field::new("userId", UlidField::default().generated(Generation::None))
				.column("user_id"),
			Field::new("secret", TextField::default().trim(false))
				.required()
				.hidden(),
			Field::new("recoveryCodes", JsonField::default())
				.column("recovery_codes")
				.required()
				.hidden(),
			Field::new("lastStep", IntegerField::default().big(true))
				.column("last_step")
				.hidden(),
			Field::new("confirmed", BooleanField::default()).required(),
			Field::new("confirmedAt", TimestampField::default().precision(3))
				.column("confirmed_at"),
			Field::new("createdAt", TimestampField::default().precision(3)).column("created_at"),
		];
		fields.extend(additional_fields);
		Ok(Self {
			records: Model::new(table, "userId", fields)?,
		})
	}

	/// Returns the record model for attaching application behavior.
	pub fn records(&self) -> &Arc<Model> {
		&self.records
	}
}

impl Auth {
	/// Selects the model for Auth's configured second-factor relation.
	pub fn with_two_factor_model(mut self, model: TwoFactorModel) -> Result<Self, DbError> {
		if model.records().table() != self.tables.second_factors {
			return Err(DbError::Definition(
				"two-factor model must use the configured Auth table".into(),
			));
		}
		self.factor_records = Some(model);
		Ok(self)
	}

	/// Reads the app's enrollment record for an account already authorized by the host.
	pub async fn two_factor_record(
		&self,
		user: &Identity,
	) -> Result<Option<ActiveRecord>, DbError> {
		let model = self.factor_records.as_ref().ok_or_else(|| {
			DbError::Definition("no application two-factor model is configured".into())
		})?;
		model
			.records()
			.query(&self.database)
			.where_eq("userId", Value::Text(user.id.clone()))?
			.first()
			.await
	}

	/// Saves app fields together with the sealed factor on the locked account connection.
	pub(super) async fn save_modeled_factor(
		&self,
		connection: &mut MySqlConnection,
		model: &TwoFactorModel,
		user_id: &str,
		sealed: String,
		factor: &Factor,
	) -> Result<(), AuthError> {
		let owner = Value::Text(user_id.into());
		let mut record = model
			.records()
			.query(&self.database)
			.where_eq("userId", owner.clone())
			.map_err(auth_record_write_error)?
			.first_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?
			.unwrap_or_else(|| model.records().create(&self.database));
		let now = Value::Timestamp(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true));
		let id = record
			.get("id")
			.map_err(auth_record_write_error)?
			.filter(|value| **value != Value::Null)
			.cloned()
			.unwrap_or_else(|| Value::Text(ulid::Ulid::new().to_string()));
		let created = if record.persisted() {
			record
				.get("createdAt")
				.map_err(auth_record_write_error)?
				.cloned()
				.unwrap_or(Value::Null)
		} else {
			now.clone()
		};
		let previously_confirmed = record.get("confirmed").map_err(auth_record_write_error)?
			== Some(&Value::Boolean(true));
		let confirmed_at = if factor.confirmed && !previously_confirmed {
			now
		} else {
			record
				.get("confirmedAt")
				.map_err(auth_record_write_error)?
				.cloned()
				.unwrap_or(Value::Null)
		};
		let bindings = [
			("id", id),
			("userId", owner),
			("confirmedAt", confirmed_at),
			("createdAt", created),
		];
		let verified = factor_fields(sealed, factor);
		for (name, value) in bindings.iter().chain(&verified) {
			record
				.set(name, value.clone())
				.map_err(auth_record_write_error)?;
		}
		record
			.save_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?;
		for (name, expected) in bindings.iter().chain(&verified) {
			if record.get(name).map_err(auth_record_write_error)? != Some(expected) {
				return Err(AuthError::InvalidInput);
			}
		}
		Ok(())
	}

	/// Runs the app's removal hook and deletes the original row in the proof transaction.
	pub(super) async fn remove_modeled_factor(
		&self,
		connection: &mut MySqlConnection,
		model: &TwoFactorModel,
		user_id: &str,
		factor: &Factor,
	) -> Result<(), AuthError> {
		let mut record = model
			.records()
			.query(&self.database)
			.where_eq("userId", Value::Text(user_id.into()))
			.map_err(auth_record_write_error)?
			.first_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?
			.ok_or(AuthError::TwoFactorCode)?;
		for (name, value) in factor_fields(self.seal_factor(user_id, factor)?, factor) {
			record.set(name, value).map_err(auth_record_write_error)?;
		}
		record
			.force_delete_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)
	}
}

/// Projects the verified state while preserving the encrypted seed and challenge payload.
fn factor_fields(sealed: String, factor: &Factor) -> [(&'static str, Value); 4] {
	let hashes = factor
		.recovery
		.iter()
		.cloned()
		.map(serde_json::Value::String)
		.collect();
	[
		("secret", Value::Text(sealed)),
		(
			"recoveryCodes",
			Value::Json(serde_json::Value::Array(hashes)),
		),
		(
			"lastStep",
			factor.last_step.map_or(Value::Null, Value::Integer),
		),
		("confirmed", Value::Boolean(factor.confirmed)),
	]
}
