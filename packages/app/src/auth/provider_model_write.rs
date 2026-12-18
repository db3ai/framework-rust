//! Persists field-composed provider records under the account's existing Auth transaction.

use chrono::{DateTime, Utc};
use sqlx::MySqlConnection;

use super::{
	Auth, AuthError, Identity, ProviderModel, ProviderProfile, ProviderSummary,
	auth_record_write_error, linked_provider,
};
use crate::auth::provider_model::{check_provider_binding, stage_provider_password};
use crate::db::{ActiveRecord, DbError, Value};

impl Auth {
	/// Selects the model for the configured provider relation before account operations run.
	pub fn with_provider_model(mut self, model: ProviderModel) -> Result<Self, DbError> {
		if model.records().table() != self.tables.providers {
			return Err(DbError::Definition(
				"provider model must use the configured Auth table".into(),
			));
		}
		self.provider_records = Some(model);
		Ok(self)
	}

	/// Loads the configured record within an account already authorized by the host.
	pub async fn provider_record(
		&self,
		user: &Identity,
		id: &str,
	) -> Result<Option<ActiveRecord>, DbError> {
		let model = self.provider_records.as_ref().ok_or_else(|| {
			DbError::Definition("no application provider model is configured".into())
		})?;
		model
			.records()
			.query(&self.database)
			.where_eq("id", Value::Text(id.into()))?
			.where_eq("userId", Value::Text(user.id.clone()))?
			.first()
			.await
	}

	/// Saves verified profile fields and app-owned values in the same record write.
	pub(super) async fn save_modeled_profile(
		&self,
		connection: &mut MySqlConnection,
		model: &ProviderModel,
		owner: &str,
		profile: &ProviderProfile,
		used: bool,
	) -> Result<ProviderSummary, AuthError> {
		let found = self
			.modeled_provider_link(connection, profile, false)
			.await?;
		let (id, mut record) = if let Some((id, linked_owner)) = found {
			if linked_owner != owner {
				return Err(linked_provider(profile, linked_owner));
			}
			let record = self
				.load_modeled_provider(connection, model, owner, &id)
				.await?;
			(id, record)
		} else {
			(
				ulid::Ulid::new().to_string(),
				model.records().create(&self.database),
			)
		};
		if !record.persisted() {
			set_provider_identity(
				&mut record,
				&id,
				owner,
				&profile.provider,
				&profile.provider_user_id,
			)?;
		}
		let verified = profile
			.email_verified_at
			.map(|milliseconds| {
				DateTime::from_timestamp_millis(milliseconds)
					.map(|value| Value::Timestamp(value.to_rfc3339()))
					.ok_or(AuthError::InvalidInput)
			})
			.transpose()?
			.unwrap_or(Value::Null);
		for (name, value) in [
			("email", optional_text(profile.email.as_deref())),
			("emailVerifiedAt", verified),
			("name", optional_text(profile.name.as_deref())),
			("label", optional_text(profile.label.as_deref())),
			("avatarUrl", optional_text(profile.avatar_url.as_deref())),
			(
				"profile",
				profile
					.profile
					.clone()
					.map(Value::Json)
					.unwrap_or(Value::Null),
			),
		] {
			record.set(name, value).map_err(auth_record_write_error)?;
		}
		if used {
			record
				.set("lastLoginAt", Value::Timestamp(Utc::now().to_rfc3339()))
				.map_err(auth_record_write_error)?;
		}
		let inserting = !record.persisted();
		let saved = record
			.save_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error);
		if inserting && matches!(saved, Err(AuthError::IdentityExists)) {
			// A locking read can see the winner even if the earlier read established a snapshot.
			if let Some((_, linked_owner)) = self
				.modeled_provider_link(connection, profile, true)
				.await?
			{
				if linked_owner != owner {
					return Err(linked_provider(profile, linked_owner));
				}
			}
		}
		saved?;
		check_provider_binding(
			&record,
			&id,
			owner,
			&profile.provider,
			&profile.provider_user_id,
			None,
		)
		.map_err(auth_record_write_error)?;
		Ok(ProviderSummary {
			id,
			provider: profile.provider.clone(),
			label: model_text(&record, "label")?,
			email: model_text(&record, "email")?,
			avatar_url: model_text(&record, "avatarUrl")?,
		})
	}

	/// Reads an exact external subject and locks the winning link when resolving a collision.
	async fn modeled_provider_link(
		&self,
		connection: &mut MySqlConnection,
		profile: &ProviderProfile,
		lock: bool,
	) -> Result<Option<(String, String)>, AuthError> {
		let lock_clause = if lock { " FOR UPDATE" } else { "" };
		Ok(sqlx::query_as(&format!(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4),CAST(user_id AS CHAR CHARACTER SET utf8mb4)
			 FROM `{}` WHERE provider=? AND provider_user_id=? AND BINARY provider_user_id=BINARY ?{lock_clause}",
			self.tables.providers,
		)).bind(&profile.provider).bind(&profile.provider_user_id).bind(&profile.provider_user_id)
			.fetch_optional(connection).await?)
	}

	/// Writes a prepared password and all app fields within the caller's account lock.
	pub(super) async fn write_modeled_password(
		&self,
		connection: &mut MySqlConnection,
		model: &ProviderModel,
		user: &Identity,
		hash: &str,
	) -> Result<(), AuthError> {
		let id: Option<String> = sqlx::query_scalar(&format!(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) FROM `{}` WHERE user_id=? AND provider='password'",
			self.tables.providers,
		)).bind(&user.id).fetch_optional(&mut *connection).await?;
		let (id, mut record) = if let Some(id) = id {
			let record = self
				.load_modeled_provider(connection, model, &user.id, &id)
				.await?;
			(id, record)
		} else {
			(
				ulid::Ulid::new().to_string(),
				model.records().create(&self.database),
			)
		};
		set_provider_identity(&mut record, &id, &user.id, "password", &user.email)?;
		record
			.set("email", Value::Text(user.email.clone()))
			.map_err(auth_record_write_error)?;
		record
			.set("label", Value::Text("Password".into()))
			.map_err(auth_record_write_error)?;
		stage_provider_password(&mut record, hash).map_err(auth_record_write_error)?;
		record
			.save_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?;
		check_provider_binding(&record, &id, &user.id, "password", &user.email, Some(hash))
			.map_err(auth_record_write_error)
	}

	/// Records password use inside the existing account and credential locks.
	pub(super) async fn touch_modeled_password(
		&self,
		connection: &mut MySqlConnection,
		model: &ProviderModel,
		id: &str,
		user: &Identity,
		hash: &str,
	) -> Result<(), AuthError> {
		let mut record = self
			.load_modeled_provider(connection, model, &user.id, id)
			.await?;
		record
			.set("lastLoginAt", Value::Timestamp(Utc::now().to_rfc3339()))
			.map_err(auth_record_write_error)?;
		record
			.save_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?;
		check_provider_binding(&record, id, &user.id, "password", &user.email, Some(hash))
			.map_err(auth_record_write_error)
	}

	/// Hydrates typed field values on the transaction that owns the account and provider locks.
	async fn load_modeled_provider(
		&self,
		connection: &mut MySqlConnection,
		model: &ProviderModel,
		owner: &str,
		id: &str,
	) -> Result<ActiveRecord, AuthError> {
		model
			.records()
			.query(&self.database)
			.where_eq("id", Value::Text(id.into()))
			.map_err(auth_record_write_error)?
			.where_eq("userId", Value::Text(owner.into()))
			.map_err(auth_record_write_error)?
			.first_on_service_connection(connection)
			.await
			.map_err(auth_record_write_error)?
			.ok_or(AuthError::Unauthenticated)
	}
}

/// Binds the canonical provider identifiers before the app's record behavior runs.
fn set_provider_identity(
	record: &mut ActiveRecord,
	id: &str,
	user_id: &str,
	provider: &str,
	subject: &str,
) -> Result<(), AuthError> {
	for (field, value) in [
		("id", id),
		("userId", user_id),
		("provider", provider),
		("providerUserId", subject),
	] {
		record
			.set(field, Value::Text(value.into()))
			.map_err(auth_record_write_error)?;
	}
	Ok(())
}

/// Converts an absent verified text attribute into SQL NULL through its field.
fn optional_text(value: Option<&str>) -> Value {
	value
		.map(|value| Value::Text(value.into()))
		.unwrap_or(Value::Null)
}

/// Reads the app's final normalized display metadata for the provider summary.
fn model_text(record: &ActiveRecord, name: &str) -> Result<Option<String>, AuthError> {
	Ok(match record.get(name).map_err(auth_record_write_error)? {
		Some(Value::Text(value)) => Some(value.clone()),
		_ => None,
	})
}
