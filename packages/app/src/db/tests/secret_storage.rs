//! Real MariaDB round trips and failure recovery for field-owned secret state.

#[path = "../../testing/mod.rs"]
mod support;

use std::sync::Arc;

use db3_app::db::fields::{
	EncryptedJsonField, PasswordField, PasswordState, StringField, UlidField,
};
use db3_app::db::{ActiveRecord, DbError, Field, Model, Value};
use db3_app::security::{ScryptOptions, ScryptPasswordHash, Security};
use serde_json::json;
use support::{with_database, TestResult};

/// Resolves the explicit verification API without exposing a hash through record reads.
fn credential(record: &ActiveRecord) -> &PasswordState {
	record
		.bound_field("password")
		.unwrap()
		.as_any()
		.downcast_ref::<PasswordState>()
		.unwrap()
}

/// A uniqueness failure preserves the old password and retains pending input for retry.
#[tokio::test]
async fn password_failed_sql_preserves_committed_hash_and_retry_state() -> TestResult {
	with_database("password_fields", |database| async move {
		sqlx::query("CREATE TABLE accounts (id CHAR(26) PRIMARY KEY, email VARCHAR(255) NOT NULL UNIQUE, password VARCHAR(255) NOT NULL) ENGINE=InnoDB")
			.execute(database.pool()).await?;
		let provider = Arc::new(ScryptPasswordHash::new(ScryptOptions { cost: 1024, ..ScryptOptions::default() })?);
		let model = Model::new("accounts", "id", vec![
			Field::new("id", UlidField::default()),
			Field::new("email", StringField::new(255)).required().unique(),
			Field::new("password", PasswordField::new(provider)).required(),
		])?;
		let mut first = model.create(&database);
		first.set("email", Value::Text("first@example.test".into()))?;
		first.set("password", Value::Text("original long password".into()))?;
		first.save().await?;
		let id = first.get("id")?.cloned().expect("eager identifier");
		let mut second = model.create(&database);
		second.set("email", Value::Text("occupied@example.test".into()))?;
		second.set("password", Value::Text("second long password".into()))?;
		second.save().await?;
		let old_hash: (String,) = sqlx::query_as("SELECT password FROM accounts WHERE email = ?")
			.bind("first@example.test").fetch_one(database.pool()).await?;
		assert!(old_hash.0.starts_with("scrypt$1$1024$8$1$64$"));
		assert!(credential(&first).verify_password("original long password").await?);
		assert_eq!(first.get("password")?, Some(&Value::Null));
		assert!(first.to_json().get("password").is_none());

		first.set("password", Value::Text("replacement long password".into()))?;
		first.set("email", Value::Text("occupied@example.test".into()))?;
		assert!(matches!(first.save().await, Err(DbError::Sql(_))));
		assert!(first.dirty());
		assert!(credential(&first).verify_password("original long password").await?);
		assert!(!credential(&first).verify_password("replacement long password").await?);
		let unchanged: (String,) = sqlx::query_as("SELECT password FROM accounts WHERE email = ?")
			.bind("first@example.test").fetch_one(database.pool()).await?;
		assert_eq!(unchanged, old_hash);

		first.set("email", Value::Text("updated@example.test".into()))?;
		first.save().await?;
		assert!(!first.dirty());
		assert!(credential(&first).verify_password("replacement long password").await?);
		assert!(!credential(&first).verify_password("original long password").await?);
		let loaded = model.query(&database).where_eq("id", id)?.first().await?.expect("stored account");
		assert!(credential(&loaded).verify_password("replacement long password").await?);
		assert!(loaded.to_json().get("password").is_none());
		assert!(model.query(&database).where_eq("password", Value::Text("replacement long password".into())).is_err());
		Ok(())
	}).await
}

/// Opted-out encrypted columns are preserved on ordinary saves and decrypted only on inclusion.
#[tokio::test]
async fn encrypted_json_projection_preserves_ciphertext_and_hides_decoded_values() -> TestResult {
	with_database("encrypted_fields", |database| async move {
		sqlx::query("CREATE TABLE accounts (id CHAR(26) PRIMARY KEY, label VARCHAR(255) NOT NULL, credentials LONGTEXT NOT NULL, backup_credentials LONGTEXT NOT NULL) ENGINE=InnoDB")
			.execute(database.pool()).await?;
		let security = Arc::new(Security::new([7; 32]));
		let mut secret = Field::new("credentials", EncryptedJsonField::new(Arc::clone(&security))).required().selected_by_default(false);
		// Visibility metadata cannot override the concrete field's mandatory omission.
		secret.options.hidden = false;
		let model = Model::new("accounts", "id", vec![
			Field::new("id", UlidField::default()),
			Field::new("label", StringField::new(255)).required(),
			secret,
			Field::new("backup", EncryptedJsonField::new(Arc::clone(&security))).column("backup_credentials").required().selected_by_default(false),
		])?;
		let mut record = model.create(&database);
		record.set("label", Value::Text("original".into()))?;
		record.set("credentials", Value::Json(json!({"token":"protected-token"})))?;
		record.set("backup", Value::Json(json!({"token":"protected-token"})))?;
		record.save().await?;
		assert!(record.to_json().get("credentials").is_none());
		assert!(record.to_json().get("backup").is_none());
		let initial: (String, String) = sqlx::query_as("SELECT credentials, backup_credentials FROM accounts")
			.fetch_one(database.pool()).await?;
		assert!(initial.0.starts_with("security:1:aes-256-gcm:"));
		assert!(!initial.0.contains("protected-token"));
		assert_ne!(initial.0, initial.1);
		assert_eq!(security.decrypt_json(&initial.0, b"accounts:credentials")?, json!({"token":"protected-token"}));

		let mut ordinary = model.query(&database).first().await?.expect("stored account");
		assert!(ordinary.get("credentials")?.is_none());
		assert!(!ordinary.bound_field("credentials")?.loaded());
		ordinary.set("label", Value::Text("updated".into()))?;
		ordinary.save().await?;
		let unchanged: (String, String) = sqlx::query_as("SELECT credentials, backup_credentials FROM accounts")
			.fetch_one(database.pool()).await?;
		assert_eq!(initial, unchanged);
		let included = model.query(&database).includes("credentials")?.first().await?.expect("explicitly loaded secret");
		assert_eq!(included.get("credentials")?, Some(&Value::Json(json!({"token":"protected-token"}))));
		assert!(included.to_json().get("credentials").is_none());
		assert!(model.query(&database).where_eq("credentials", Value::Null).is_err());

		sqlx::query("UPDATE accounts SET credentials = backup_credentials").execute(database.pool()).await?;
		assert!(model.query(&database).first().await?.is_some());
		let failure = match model.query(&database).includes("credentials")?.first().await {
			Err(error) => error,
			Ok(_) => panic!("ciphertext moved from a different physical column must not authenticate"),
		};
		let message = format!("{failure:?}");
		assert!(!message.contains("protected-token"));
		assert!(!message.contains(&initial.1));
		Ok(())
	}).await
}
