//! Field composition for application-owned authentication providers.

use std::sync::Arc;

use crate::db::fields::{
	EmailField, Generation, JsonField, PasswordField, PasswordState, StringField, TextField,
	TimestampAuto, TimestampField, UlidField,
};
use crate::db::{ActiveRecord, DbError, Field, Model, Value};

/// An authentication provider relation with canonical credential and app-owned fields.
#[derive(Clone)]
pub struct ProviderModel {
	records: Arc<Model>,
}

impl ProviderModel {
	/// Defines provider fields on the table selected by the application's Auth migrations.
	pub fn define(
		table: impl Into<String>,
		additional_fields: Vec<Field>,
	) -> Result<Self, DbError> {
		let mut fields = vec![
			Field::new("id", UlidField::default().generated(Generation::None)),
			Field::new("userId", UlidField::default().generated(Generation::None))
				.column("user_id")
				.required(),
			Field::new("provider", StringField::new(64)).required(),
			Field::new("providerUserId", StringField::new(255))
				.column("provider_user_id")
				.required(),
			Field::new("email", EmailField::default()),
			Field::new("label", StringField::new(255)),
			Field::new("name", StringField::new(255)),
			Field::new("avatarUrl", TextField::default()).column("avatar_url"),
			Field::new("emailVerifiedAt", TimestampField::default().precision(3))
				.column("email_verified_at"),
			Field::new("profile", JsonField::default()),
			Field::new("password", PasswordField::default()),
			Field::new("lastLoginAt", TimestampField::default().precision(3))
				.column("last_used_at"),
			Field::new(
				"createdAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Create),
			)
			.column("created_at"),
			Field::new(
				"updatedAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Both),
			)
			.column("updated_at"),
		];
		fields.extend(additional_fields);
		Ok(Self {
			records: Model::new(table, "id", fields)?,
		})
	}

	/// Returns the field model for attaching app behavior and defining extra columns.
	pub fn records(&self) -> &Arc<Model> {
		&self.records
	}
}

/// Stages the verifier computed by Auth outside the account lock in the normal password field.
pub(super) fn stage_provider_password(
	record: &mut ActiveRecord,
	hash: &str,
) -> Result<(), DbError> {
	let state = record
		.bound_field_mut("password")?
		.as_any_mut()
		.downcast_mut::<PasswordState>()
		.ok_or_else(|| DbError::Definition("provider model lost its password field".into()))?;
	state.stage_prepared_hash(hash.to_owned());
	Ok(())
}

/// Checks that the app's write preserves the verified subject, account and private credential.
pub(super) fn check_provider_binding(
	record: &ActiveRecord,
	id: &str,
	user_id: &str,
	provider: &str,
	subject: &str,
	hash: Option<&str>,
) -> Result<(), DbError> {
	for (field, expected) in [
		("id", id),
		("userId", user_id),
		("provider", provider),
		("providerUserId", subject),
	] {
		if !matches!(record.get(field)?, Some(Value::Text(value)) if value == expected) {
			return Err(DbError::Definition(
				"provider behavior changed the Auth binding".into(),
			));
		}
	}
	let credential = record
		.bound_field("password")?
		.as_any()
		.downcast_ref::<PasswordState>();
	if !credential.is_some_and(|state| state.stored_hash_matches(hash)) {
		return Err(DbError::Definition(
			"provider behavior changed the Auth credential".into(),
		));
	}
	Ok(())
}
