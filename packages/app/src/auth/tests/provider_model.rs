//! Shared provider model transitions on a disposable application database.

use std::path::PathBuf;
use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};

use db3_app::auth::{
	Auth, AuthError, AuthOptions, AuthProvider, AuthTables, ProviderFuture, ProviderModel,
	ProviderProfile, TokenOptions,
};
use db3_app::db::fields::{PasswordState, StringField};
use db3_app::db::{ActiveRecord, BehaviorFuture, DbError, Field, RecordBehavior, Value};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

use super::{TestResult, passwords, with_database};

/// Carries the verified registration, rotation and ownership inputs for the shared case.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProviderCase {
	version: u8,
	table: String,
	identity: IdentityFixture,
	replacement_password: String,
	other_identity: String,
	labels: Labels,
	provider: ProviderFixture,
}

/// Identifies the synthetic account and its local fixture credential.
#[derive(Deserialize)]
struct IdentityFixture {
	name: String,
	email: String,
	password: String,
}

/// Provides raw input for the app's field-owned normalization.
#[derive(Clone, Deserialize)]
struct Labels {
	linked: String,
	used: String,
}

/// Selects verified values for each synthetic provider response.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProviderFixture {
	name: String,
	subject: String,
	link_proof: String,
	refresh_proof: String,
	rejected_proof: String,
	rejected_enrollment_proof: String,
	rejected_email: String,
	link_label: String,
	refresh_label: String,
	rejected_label: String,
	race_proof: String,
	race_subject: String,
	race_email: String,
}

/// Supplies only fixture-owned verified identities through the normal driver contract.
struct NotesProvider {
	fixture: ProviderFixture,
	email: String,
}

impl AuthProvider for NotesProvider {
	/// Identifies the fixture's registered provider.
	fn provider(&self) -> &str {
		&self.fixture.name
	}

	/// Resolves the synthetic proof into verified metadata without any external calls.
	fn verify(&self, input: JsonValue) -> ProviderFuture<'_> {
		Box::pin(async move {
			let p = &self.fixture;
			let Some(proof) = input.as_str() else {
				return Ok(None);
			};
			let (subject, email, label) = match proof {
				proof if proof == p.link_proof => (&p.subject, &self.email, &p.link_label),
				proof if proof == p.refresh_proof => (&p.subject, &self.email, &p.refresh_label),
				proof if proof == p.rejected_proof => (&p.subject, &self.email, &p.rejected_label),
				proof if proof == p.rejected_enrollment_proof => {
					(&p.rejected_email, &p.rejected_email, &p.rejected_label)
				}
				proof if proof == p.race_proof => (&p.race_subject, &p.race_email, &p.link_label),
				_ => return Ok(None),
			};
			Ok(Some(ProviderProfile {
				provider: p.name.clone(),
				provider_user_id: subject.clone(),
				email: Some(email.clone()),
				email_verified_at: None,
				name: None,
				avatar_url: None,
				label: Some(label.clone()),
				profile: None,
			}))
		})
	}
}

/// Sets a required app field and controls the fixture's deliberately refused transitions.
struct NotesProviderBehavior {
	labels: Labels,
	rejected_label: String,
	reject_password: Arc<AtomicBool>,
}

impl RecordBehavior for NotesProviderBehavior {
	/// Derives the app label from verified use and rejects configured fixture writes.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			let label = if matches!(record.get("lastLoginAt")?, Some(Value::Timestamp(_))) {
				&self.labels.used
			} else {
				&self.labels.linked
			};
			record.set("auditLabel", Value::Text(label.clone()))?;
			if matches!(record.get("label")?, Some(Value::Text(label)) if label == &self.rejected_label)
				|| (self.reject_password.load(Ordering::Relaxed)
					&& matches!(record.get("provider")?, Some(Value::Text(provider)) if provider == "password"))
			{
				return Err(DbError::Definition(
					"Notes provider model rejected the write".into(),
				));
			}
			Ok(())
		})
	}
}

/// Checks the modeled credential through its private comparison interface.
async fn verifies(record: &ActiveRecord, password: &str) -> Result<bool, DbError> {
	record
		.bound_field("password")?
		.as_any()
		.downcast_ref::<PasswordState>()
		.ok_or_else(|| DbError::Definition("missing modeled password state".into()))?
		.verify_password(password)
		.await
}

/// Exercises provider creation, authenticated refresh, rollback and concurrent enrollment.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_auth_provider_model_runs_app_behavior() -> TestResult {
	let contracts =
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contracts directory")?);
	let spec: ProviderCase = serde_json::from_slice(&std::fs::read(
		contracts.join("fixtures/auth-provider-model-v1.json"),
	)?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_providers", |database| async move {
		let p = &spec.provider;
		let reject_password = Arc::new(AtomicBool::new(false));
		let model = ProviderModel::define(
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
			Arc::new(NotesProviderBehavior {
				labels: spec.labels.clone(),
				rejected_label: p.rejected_label.clone(),
				reject_password: Arc::clone(&reject_password),
			}),
		)?;
		let open = || -> Result<Auth, Box<dyn std::error::Error + Send + Sync>> {
			let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?
				.with_persistence_tables(AuthTables {
					providers: spec.table.clone(),
					..Default::default()
				})?
				.with_provider_model(model.clone())?;
			auth.register_provider(Arc::new(NotesProvider {
				fixture: p.clone(),
				email: spec.identity.email.clone(),
			}))?;
			Ok(auth)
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
				TokenOptions::default(),
			)
			.await?;
		let providers = auth.providers_for(&issued.user).await?;
		assert_eq!(providers.len(), 1);
		let password_id = &providers[0].id;
		let credential = auth
			.provider_record(&issued.user, password_id)
			.await?
			.ok_or("missing credential record")?;
		let on_link = Value::Text(spec.labels.linked.trim().into());
		let on_use = Value::Text(spec.labels.used.trim().into());
		assert_eq!(credential.get("auditLabel")?, Some(&on_link));
		assert!(verifies(&credential, &spec.identity.password).await?);
		assert!(credential.to_json().get("password").is_none());
		let linked = auth
			.link_provider(&issued.user, &p.name, json!(p.link_proof))
			.await?
			.ok_or("missing provider link")?;
		let original = auth
			.provider_record(&issued.user, &linked.id)
			.await?
			.ok_or("missing modeled link")?;
		assert_eq!(original.get("auditLabel")?, Some(&on_link));
		assert_eq!(original.get("lastLoginAt")?, Some(&Value::Null));
		assert!(original.to_json().get("auditLabel").is_none());
		let mut unrelated = issued.user.clone();
		unrelated.id = spec.other_identity.clone();
		assert!(
			auth.provider_record(&unrelated, &linked.id)
				.await?
				.is_none()
		);
		let auth = open()?;

		let signed_in = auth
			.issue_token_for_provider(&p.name, json!(p.refresh_proof), TokenOptions::default())
			.await?
			.ok_or("missing external sign-in")?;
		assert_eq!(signed_in.user.id, issued.user.id);
		let used = auth
			.provider_record(&issued.user, &linked.id)
			.await?
			.ok_or("missing used provider")?;
		assert_eq!(used.get("auditLabel")?, Some(&on_use));
		assert_eq!(
			used.get("label")?,
			Some(&Value::Text(p.refresh_label.clone()))
		);
		assert!(matches!(
			used.get("lastLoginAt")?,
			Some(Value::Timestamp(_))
		));
		assert!(matches!(
			auth.issue_token_for_provider(
				&p.name,
				json!(p.rejected_proof),
				TokenOptions::default()
			)
			.await,
			Err(AuthError::InvalidInput)
		));
		let refused = auth
			.provider_record(&issued.user, &linked.id)
			.await?
			.ok_or("missing unchanged provider")?;
		assert_eq!(refused.get("label")?, used.get("label")?);
		assert_eq!(refused.get("lastLoginAt")?, used.get("lastLoginAt")?);
		assert!(matches!(
			auth.issue_token_for_provider(
				&p.name,
				json!(p.rejected_enrollment_proof),
				TokenOptions::default()
			)
			.await,
			Err(AuthError::InvalidInput)
		));
		let rejected_accounts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE email=?")
			.bind(&p.rejected_email)
			.fetch_one(database.pool())
			.await?;
		assert_eq!(rejected_accounts, 0);

		let signed_in = auth
			.issue_token_for_password(
				&spec.identity.email,
				&spec.identity.password,
				TokenOptions::default(),
			)
			.await?
			.ok_or("missing password sign-in")?;
		assert_eq!(signed_in.user.id, issued.user.id);
		let password = auth
			.provider_record(&issued.user, password_id)
			.await?
			.ok_or("missing used password provider")?;
		assert_eq!(password.get("auditLabel")?, Some(&on_use));
		reject_password.store(true, Ordering::Relaxed);
		assert!(matches!(
			auth.change_password_provider(
				&issued.user,
				&spec.identity.password,
				&spec.replacement_password
			)
			.await,
			Err(AuthError::InvalidInput)
		));
		reject_password.store(false, Ordering::Relaxed);
		let preserved = auth
			.provider_record(&issued.user, password_id)
			.await?
			.ok_or("missing preserved credential")?;
		assert!(verifies(&preserved, &spec.identity.password).await?);
		assert!(auth.authenticate_token(&signed_in.token).await?.is_some());
		assert!(
			auth.change_password_provider(
				&issued.user,
				&spec.identity.password,
				&spec.replacement_password
			)
			.await?
		);
		let replacement = auth
			.provider_record(&issued.user, password_id)
			.await?
			.ok_or("missing replacement verifier")?;
		assert!(verifies(&replacement, &spec.replacement_password).await?);
		assert!(auth.authenticate_token(&signed_in.token).await?.is_none());

		let reset = auth.create_password_reset_token(&issued.user).await?;
		reject_password.store(true, Ordering::Relaxed);
		assert!(matches!(
			auth.reset_password(&reset.token, None, &spec.identity.password)
				.await,
			Err(AuthError::InvalidInput),
		));
		reject_password.store(false, Ordering::Relaxed);
		assert!(
			auth.is_password_reset_token_usable(&issued.user, &reset.token)
				.await?
		);
		let preserved = auth
			.provider_record(&issued.user, password_id)
			.await?
			.ok_or("missing post-recovery credential")?;
		assert!(verifies(&preserved, &spec.replacement_password).await?);
		let recovered = auth
			.reset_password(&reset.token, None, &spec.identity.password)
			.await?
			.ok_or("missing recovered account")?;
		assert_eq!(recovered.id, issued.user.id);
		assert!(
			!auth
				.is_password_reset_token_usable(&issued.user, &reset.token)
				.await?
		);

		let (first, second) = tokio::join!(
			auth.issue_token_for_provider(&p.name, json!(p.race_proof), TokenOptions::default()),
			auth.issue_token_for_provider(&p.name, json!(p.race_proof), TokenOptions::default()),
		);
		assert_eq!(
			first?.ok_or("first enrollment missing")?.user.id,
			second?.ok_or("second enrollment missing")?.user.id
		);
		let rows: i64 = sqlx::query_scalar(&format!(
			"SELECT COUNT(*) FROM `{}` WHERE provider=? AND provider_user_id=?",
			spec.table
		))
		.bind(&p.name)
		.bind(&p.race_subject)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(rows, 1);
		Ok(())
	})
	.await
}
