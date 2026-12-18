//! Shared application recovery model contract exercised through normal Auth operations.

use std::{
	path::PathBuf,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use chrono::{DateTime, SecondsFormat, Utc};
use db3_app::auth::{
	Auth, AuthError, AuthOptions, AuthTables, PasswordResetExpiry, PasswordResetModel, TokenOptions,
};
use db3_app::db::fields::StringField;
use db3_app::db::{ActiveRecord, BehaviorFuture, DbError, Field, RecordBehavior, Value};
use serde::Deserialize;

use super::{TestResult, passwords, with_database};

/// Carries fixed recovery metadata and synthetic credentials shared by all editions.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecoveryCase {
	version: u8,
	table: String,
	identity: IdentityFixture,
	replacement_password: String,
	other_identity: String,
	label: String,
	deadline: DateTime<Utc>,
}

/// Identifies the account whose recovery proof the app is allowed to issue.
#[derive(Deserialize)]
struct IdentityFixture {
	name: String,
	email: String,
	password: String,
}

/// Assigns an application field before storing a proof on Auth's transaction.
struct NotesRecoveryBehavior {
	label: String,
	reject: Arc<AtomicBool>,
}

impl RecordBehavior for NotesRecoveryBehavior {
	/// Derives the label for proofs admitted by the fixture.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			if self.reject.load(Ordering::Relaxed) {
				return Err(DbError::Definition(
					"Notes recovery model rejected creation".into(),
				));
			}
			record.set("auditLabel", Value::Text(self.label.clone()))?;
			Ok(())
		})
	}
}

/// Proves that ordinary and delivery-owned issuance use the same app model.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_auth_recovery_model_runs_issuance_behavior() -> TestResult {
	let contracts =
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contracts directory")?);
	let spec: RecoveryCase = serde_json::from_slice(&std::fs::read(
		contracts.join("fixtures/auth-recovery-model-v1.json"),
	)?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_reset_model", |database| async move {
		let reject = Arc::new(AtomicBool::new(false));
		let model = PasswordResetModel::define(
			spec.table.clone(),
			vec![
				Field::new("auditLabel", StringField::new(64).trim(true))
					.column("audit_label")
					.required()
					.hidden(),
			],
		)?;
		model.records().attach_behavior(
			"notes-recovery-label",
			Arc::new(NotesRecoveryBehavior {
				label: spec.label.clone(),
				reject: Arc::clone(&reject),
			}),
		)?;
		let open = || -> Result<Auth, Box<dyn std::error::Error + Send + Sync>> {
			Ok(
				Auth::new(database.clone(), AuthOptions::default(), passwords())?
					.with_persistence_tables(AuthTables {
						password_resets: spec.table.clone(),
						..Default::default()
					})?
					.with_password_reset_model(model.clone())?,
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
		let original = auth
			.register_with_password(
				&spec.identity.name,
				&spec.identity.email,
				&spec.identity.password,
				TokenOptions::default(),
			)
			.await?;
		let expiry = PasswordResetExpiry::Deadline(spec.deadline);
		reject.store(true, Ordering::Relaxed);
		assert!(matches!(
			auth.create_password_reset_token_with_expiry(&original.user, expiry)
				.await,
			Err(AuthError::InvalidInput)
		));
		reject.store(false, Ordering::Relaxed);
		let count: i64 = sqlx::query_scalar(&format!(
			"SELECT COUNT(*) FROM `{}` WHERE user_id=?",
			spec.table
		))
		.bind(&original.user.id)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(count, 0);

		// A failed delivery transaction may discard the proof even after its model saves.
		let mut delivery = database.pool().begin().await?;
		let rolled_back = auth
			.create_password_reset_token_in_transaction_with_expiry(
				&mut delivery,
				&original.user,
				expiry,
			)
			.await?;
		delivery.rollback().await?;
		assert!(
			auth.password_reset_record(&original.user, &rolled_back.token)
				.await?
				.is_none()
		);
		assert!(
			!auth
				.is_password_reset_token_usable(&original.user, &rolled_back.token)
				.await?
		);
		let proof = auth
			.create_password_reset_token_with_expiry(&original.user, expiry)
			.await?;
		assert_eq!(proof.expires_at, spec.deadline.timestamp_millis());
		let mut unrelated = original.user.clone();
		unrelated.id = spec.other_identity;
		assert!(
			auth.password_reset_record(&unrelated, &proof.token)
				.await?
				.is_none()
		);
		let auth = open()?;
		let saved = auth
			.password_reset_record(&original.user, &proof.token)
			.await?
			.ok_or("missing recovery record")?;
		assert_eq!(
			saved.get("auditLabel")?,
			Some(&Value::Text(spec.label.trim().into()))
		);
		assert_eq!(
			saved.get("expiresAt")?,
			Some(&Value::Timestamp(
				spec.deadline.to_rfc3339_opts(SecondsFormat::Millis, true)
			))
		);
		assert_eq!(saved.get("usedAt")?, Some(&Value::Null));
		assert!(saved.to_json().get("auditLabel").is_none());
		assert!(saved.to_json().get("tokenHash").is_none());
		assert!(
			auth.is_password_reset_token_usable(&original.user, &proof.token)
				.await?
		);

		let recovered = auth
			.reset_password(&proof.token, None, &spec.replacement_password)
			.await?
			.ok_or("modeled recovery proof could not be redeemed")?;
		assert_eq!(recovered.id, original.user.id);
		assert!(
			auth.reset_password(&proof.token, None, &spec.replacement_password)
				.await?
				.is_none()
		);
		assert!(auth.authenticate_token(&original.token).await?.is_none());
		let consumed = auth
			.password_reset_record(&original.user, &proof.token)
			.await?
			.ok_or("missing consumed proof")?;
		assert_eq!(consumed.get("auditLabel")?, saved.get("auditLabel")?);
		assert!(matches!(consumed.get("usedAt")?, Some(Value::Timestamp(_))));
		Ok(())
	})
	.await
}
