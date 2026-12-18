//! Runs the shared app-owned session lifecycle through Auth and the installed field model.

use std::{path::PathBuf, sync::Arc};

use db3_app::auth::{Auth, AuthError, AuthOptions, AuthTables, SessionModel, TokenOptions};
use db3_app::db::fields::StringField;
use db3_app::db::{ActiveRecord, BehaviorFuture, DbError, Field, RecordBehavior, Value};
use serde::Deserialize;

use super::{TestResult, passwords, with_database};

/// Describes the same database relation and session transitions in each edition.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionCase {
	version: u8,
	table: String,
	identity: Credentials,
	label: Labels,
	device: Device,
	other_identity: String,
}

/// A synthetic account used only in the disposable database.
#[derive(Deserialize)]
struct Credentials {
	name: String,
	email: String,
	password: String,
}

/// App values that the field must normalize before persistence.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Labels {
	on_issue: String,
	on_usage: String,
}

/// Fixture metadata for the successful and rejected session writes.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Device {
	name: String,
	rejected_name: String,
	accepted_ip: String,
	rejected_ip: String,
}

/// Writes application metadata on issuance and authenticated use.
struct NotesSessionBehavior {
	labels: Labels,
	device: Device,
}

impl RecordBehavior for NotesSessionBehavior {
	/// Assigns the private label and rejects the fixture's disallowed writes.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			let label = if record.persisted() {
				&self.labels.on_usage
			} else {
				&self.labels.on_issue
			};
			record.set("auditLabel", Value::Text(label.clone()))?;
			if matches!(record.get("name")?, Some(Value::Text(name)) if name == &self.device.rejected_name)
				|| matches!(record.get("ipAddress")?, Some(Value::Text(ip)) if ip == &self.device.rejected_ip)
			{
				return Err(DbError::Definition(
					"Notes session model rejected the write".into(),
				));
			}
			Ok(())
		})
	}
}

/// Proves issuance, hydration, usage rejection, usage persistence and revocation with the app model.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_auth_session_model_runs_app_behavior() -> TestResult {
	let contracts =
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contracts directory")?);
	let spec: SessionCase = serde_json::from_slice(&std::fs::read(
		contracts.join("fixtures/auth-session-model-v1.json"),
	)?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_sessions", |database| async move {
		let model = SessionModel::define(
			spec.table.clone(),
			vec![
				Field::new("auditLabel", StringField::new(64).trim(true))
					.column("audit_label")
					.required()
					.hidden(),
			],
		)?;
		model.records().attach_behavior(
			"notes-audit-label",
			Arc::new(NotesSessionBehavior {
				labels: spec.label.clone(),
				device: spec.device.clone(),
			}),
		)?;
		let open = || -> Result<Auth, Box<dyn std::error::Error + Send + Sync>> {
			Ok(
				Auth::new(database.clone(), AuthOptions::default(), passwords())?
					.with_persistence_tables(AuthTables {
						sessions: spec.table.clone(),
						..Default::default()
					})?
					.with_session_model(model.clone())?
					.with_session_expiry(None)?,
			)
		};
		let auth = open()?;
		auth.install_schema().await?;
		sqlx::query(&format!(
			"ALTER TABLE `{}` ADD COLUMN audit_label VARCHAR(64) NOT NULL",
			spec.table
		))
		.execute(database.pool())
		.await?;
		let issued = auth
			.register_with_password(
				&spec.identity.name,
				&spec.identity.email,
				&spec.identity.password,
				TokenOptions {
					name: Some(spec.device.name.clone()),
					..Default::default()
				},
			)
			.await?;
		let initial = auth
			.session_record(&issued.user, &issued.session_id)
			.await?
			.ok_or("missing session record")?;
		let on_issue = Value::Text(spec.label.on_issue.trim().into());
		assert_eq!(initial.get("auditLabel")?, Some(&on_issue));
		assert_eq!(initial.get("lastUsedAt")?, Some(&Value::Null));
		assert_eq!(initial.get("expiresAt")?, Some(&Value::Null));
		assert_eq!(issued.expires_at, None);
		for name in ["auditLabel", "tokenHash", "userAgent"] {
			assert!(initial.to_json().get(name).is_none(), "exposed {name}");
		}
		assert!(matches!(
			auth.create_token(
				&issued.user,
				TokenOptions {
					name: Some(spec.device.rejected_name.clone()),
					..Default::default()
				}
			)
			.await,
			Err(AuthError::InvalidInput)
		));
		let sessions = auth.tokens_for(&issued.user).await?;
		assert_eq!(sessions.len(), 1);
		assert_eq!(sessions[0].expires_at, None);

		let auth = open()?;
		let mut unrelated = issued.user.clone();
		unrelated.id = spec.other_identity;
		assert!(
			auth.session_record(&unrelated, &issued.session_id)
				.await?
				.is_none()
		);
		let result = auth
			.authenticate_token_with_usage(&issued.token, Some(&spec.device.rejected_ip))
			.await;
		assert!(
			matches!(result, Err(AuthError::InvalidInput)),
			"unexpected rejected usage result: {result:?}"
		);
		let refused = auth
			.session_record(&issued.user, &issued.session_id)
			.await?
			.ok_or("missing refused session")?;
		assert_eq!(refused.get("auditLabel")?, Some(&on_issue));
		assert_eq!(refused.get("lastUsedAt")?, Some(&Value::Null));
		assert_eq!(refused.get("ipAddress")?, Some(&Value::Null));

		assert_eq!(
			auth.authenticate_token_with_usage(&issued.token, Some(&spec.device.accepted_ip))
				.await?,
			Some(issued.user.clone())
		);
		let updated = auth
			.session_record(&issued.user, &issued.session_id)
			.await?
			.ok_or("missing used session")?;
		assert_eq!(
			updated.get("auditLabel")?,
			Some(&Value::Text(spec.label.on_usage.trim().into()))
		);
		assert!(matches!(
			updated.get("lastUsedAt")?,
			Some(Value::Timestamp(_))
		));
		assert_eq!(
			updated.get("ipAddress")?,
			Some(&Value::Text(spec.device.accepted_ip))
		);
		assert!(auth.revoke_token(&issued.user, &issued.session_id).await?);
		assert!(auth.authenticate_token(&issued.token).await?.is_none());
		Ok(())
	})
	.await
}
