//! Exercises application-owned authenticator records through public Auth operations.

use std::{
	path::PathBuf,
	sync::{
		Arc,
		atomic::{AtomicU8, AtomicUsize, Ordering},
	},
};

use db3_app::auth::{
	Auth, AuthError, AuthOptions, AuthTables, Identity, TokenOptions, TwoFactorModel, totp_code,
};
use db3_app::db::fields::{IntegerField, StringField};
use db3_app::db::{ActiveRecord, BehaviorFuture, DbError, Field, RecordBehavior, Value};
use db3_app::security::Security;
use serde::Deserialize;

use super::{TestResult, passwords, with_database};

type FactorTestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Contains the synthetic account and the app fields shared by the edition fixtures.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FactorCase {
	version: u8,
	table: String,
	identity: FixtureIdentity,
	other_identity: String,
	issuer: String,
	labels: Labels,
	wrong_proof: String,
	recovery_code_count: usize,
}

#[derive(Deserialize)]
struct FixtureIdentity {
	name: String,
	email: String,
	password: String,
}

#[derive(Deserialize)]
struct Labels {
	pending: String,
	confirmed: String,
}

const REFUSE_SAVE: u8 = 1;
const REFUSE_DELETE: u8 = 2;

/// Records application fields and allows the test to refuse one kind of transition.
struct NotesFactorBehavior {
	labels: Labels,
	refusal: AtomicU8,
	delete_calls: AtomicUsize,
	recovery_code_count: usize,
}

impl RecordBehavior for NotesFactorBehavior {
	/// Sets a required label and counts committed writes through the application model.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			let label = if record.get("confirmed")? == Some(&Value::Boolean(true)) {
				&self.labels.confirmed
			} else {
				&self.labels.pending
			};
			let count = match record.get("auditWrites")? {
				Some(Value::Integer(count)) => *count,
				_ => 0,
			};
			record.set("auditLabel", Value::Text(label.clone()))?;
			record.set("auditWrites", Value::Integer(count + 1))?;
			if self.refusal.load(Ordering::Relaxed) == REFUSE_SAVE {
				return Err(DbError::Definition(
					"Notes two-factor model rejected the save".into(),
				));
			}
			Ok(())
		})
	}

	/// Runs the app's removal rule after Auth has accepted the proof.
	fn before_delete<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			if !matches!(record.get("recoveryCodes")?, Some(Value::Json(serde_json::Value::Array(codes))) if codes.len() + 1 == self.recovery_code_count)
			{
				return Err(DbError::Definition(
					"removal hook did not observe the accepted proof".into(),
				));
			}
			self.delete_calls.fetch_add(1, Ordering::Relaxed);
			if self.refusal.load(Ordering::Relaxed) == REFUSE_DELETE {
				return Err(DbError::Definition(
					"Notes two-factor model rejected removal".into(),
				));
			}
			Ok(())
		})
	}
}

/// Checks committed model metadata and absence of private values in the public projection.
async fn audit_record(
	auth: &Auth,
	user: &Identity,
	count: i64,
	label: &str,
	confirmed: bool,
) -> FactorTestResult<ActiveRecord> {
	let record = auth
		.two_factor_record(user)
		.await?
		.ok_or("missing modeled enrollment")?;
	assert_eq!(record.get("auditWrites")?, Some(&Value::Integer(count)));
	assert_eq!(
		record.get("auditLabel")?,
		Some(&Value::Text(label.trim().into()))
	);
	assert_eq!(record.get("confirmed")?, Some(&Value::Boolean(confirmed)));
	assert_eq!(
		matches!(record.get("confirmedAt")?, Some(Value::Timestamp(_))),
		confirmed
	);
	assert!(matches!(
		record.get("createdAt")?,
		Some(Value::Timestamp(_))
	));
	let projection = record.to_json();
	for field in ["auditLabel", "auditWrites", "secret", "recoveryCodes"] {
		assert!(
			projection.get(field).is_none(),
			"factor projection exposed {field}"
		);
	}
	Ok(record)
}

/// Inspects only the saved failure counter using the disposable fixture's own key.
fn failures(
	record: &ActiveRecord,
	security: &Security,
	table: &str,
	user: &Identity,
) -> FactorTestResult<i64> {
	let Some(Value::Text(sealed)) = record.get("secret")? else {
		return Err("missing sealed factor record".into());
	};
	let context = format!("auth:two-factor-secret:{table}:{}", user.id);
	let decoded = security.decrypt_json(sealed, context.as_bytes())?;
	Ok(decoded
		.get("failures")
		.and_then(serde_json::Value::as_i64)
		.unwrap_or(0))
}

/// Counts sessions independently of Auth's request state.
async fn session_count(auth: &Auth, user: &Identity) -> FactorTestResult<i64> {
	Ok(
		sqlx::query_scalar("SELECT COUNT(*) FROM auth_tokens WHERE user_id=?")
			.bind(&user.id)
			.fetch_one(auth.database().pool())
			.await?,
	)
}

/// Verifies committed and refused model transitions against a disposable schema.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_auth_two_factor_model_runs_account_lifecycle() -> TestResult {
	let contracts =
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contracts directory")?);
	let spec: FactorCase = serde_json::from_slice(&std::fs::read(
		contracts.join("fixtures/auth-two-factor-model-v1.json"),
	)?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_factor", |database| async move {
		let behavior = Arc::new(NotesFactorBehavior {
			labels: spec.labels,
			refusal: AtomicU8::new(0),
			delete_calls: AtomicUsize::new(0),
			recovery_code_count: spec.recovery_code_count,
		});
		let security = Arc::new(Security::from_key(&Security::generate_key()?)?);
		let model = TwoFactorModel::define(spec.table.clone(), vec![
			Field::new("auditLabel", StringField::new(64).trim(true)).column("audit_label").required().hidden(),
			Field::new("auditWrites", IntegerField::default()).column("audit_writes").required().hidden(),
		])?;
		model.records().attach_behavior("notes-factor-audit", behavior.clone())?;
		let open = |modeled| -> FactorTestResult<Auth> {
			let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?
				.with_persistence_tables(AuthTables { second_factors: spec.table.clone(), ..Default::default() })?;
			let auth = if modeled { auth.with_two_factor_model(model.clone())? } else { auth };
			auth.set_two_factor_security(Arc::clone(&security))?;
			Ok(auth)
		};
		let legacy = open(false)?;
		legacy.install_schema().await?;
		let legacy_email = format!("legacy-{}", spec.identity.email);
		let legacy_user = legacy.register_with_password(&spec.identity.name, &legacy_email, &spec.identity.password, TokenOptions::default()).await?.user;
		let legacy_setup = legacy.start_two_factor(&legacy_user, &spec.issuer).await?;
		let legacy_code = totp_code(&legacy_setup.secret, chrono::Utc::now().timestamp() / 30)?;
		let legacy_codes = legacy.confirm_two_factor(&legacy_user, &legacy_code).await?;

		// Backfill app fields on the existing schema before binding the model.
		let table = &spec.table;
		sqlx::query(&format!("ALTER TABLE `{table}` ADD COLUMN audit_label VARCHAR(64) NULL, ADD COLUMN audit_writes INT NULL"))
			.execute(database.pool()).await?;
		sqlx::query(&format!("UPDATE `{table}` SET audit_label=?, audit_writes=0 WHERE user_id=?"))
			.bind(behavior.labels.confirmed.trim()).bind(&legacy_user.id).execute(database.pool()).await?;
		sqlx::query(&format!("ALTER TABLE `{table}` MODIFY COLUMN audit_label VARCHAR(64) NOT NULL, MODIFY COLUMN audit_writes INT NOT NULL"))
			.execute(database.pool()).await?;
		let auth = open(true)?;
		let user = auth.register_with_password(&spec.identity.name, &spec.identity.email, &spec.identity.password, TokenOptions::default()).await?.user;
		let first = auth.start_two_factor(&user, &spec.issuer).await?;
		let pending = audit_record(&auth, &user, 1, &behavior.labels.pending, false).await?;
		assert!(matches!(pending.get("id")?, Some(Value::Text(id)) if id.len() == 26));
		let mut unrelated = user.clone();
		unrelated.id = spec.other_identity;
		assert!(auth.two_factor_record(&unrelated).await?.is_none());
		behavior.refusal.store(REFUSE_SAVE, Ordering::Relaxed);
		assert!(matches!(auth.start_two_factor(&user, &spec.issuer).await, Err(AuthError::InvalidInput)));
		let preserved = audit_record(&auth, &user, 1, &behavior.labels.pending, false).await?;
		assert_eq!(preserved.get("id")?, pending.get("id")?);
		assert_eq!(behavior.delete_calls.load(Ordering::Relaxed), 0);
		behavior.refusal.store(0, Ordering::Relaxed);
		let code = totp_code(&first.secret, chrono::Utc::now().timestamp() / 30)?;
		let codes = auth.confirm_two_factor(&user, &code).await?;
		assert_eq!(codes.len(), spec.recovery_code_count);
		let confirmed = audit_record(&auth, &user, 2, &behavior.labels.confirmed, true).await?;
		assert_eq!(confirmed.get("id")?, pending.get("id")?);
		let initial_sessions = session_count(&auth, &user).await?;
		let Err(AuthError::TwoFactorRequired(challenge)) = auth.issue_token_for_password(&spec.identity.email, &spec.identity.password, TokenOptions::default()).await else {
			return Err("password sign-in must require the stored factor".into());
		};
		audit_record(&auth, &user, 3, &behavior.labels.confirmed, true).await?;
		assert!(matches!(auth.complete_two_factor(&challenge.0, &spec.wrong_proof, TokenOptions::default()).await, Err(AuthError::TwoFactorCode)));
		let failed = audit_record(&auth, &user, 4, &behavior.labels.confirmed, true).await?;
		assert_eq!(failures(&failed, &security, &spec.table, &user)?, 1);
		assert_eq!(session_count(&auth, &user).await?, initial_sessions);

		let auth = open(true)?;
		behavior.refusal.store(REFUSE_SAVE, Ordering::Relaxed);
		assert!(matches!(auth.complete_two_factor(&challenge.0, &codes[0], TokenOptions::default()).await, Err(AuthError::InvalidInput)));
		let rolled_back = audit_record(&auth, &user, 4, &behavior.labels.confirmed, true).await?;
		assert_eq!(failures(&rolled_back, &security, &spec.table, &user)?, 1);
		assert_eq!(session_count(&auth, &user).await?, initial_sessions);
		assert_eq!(auth.two_factor_status(&user).await?.recovery_codes_left, spec.recovery_code_count);
		behavior.refusal.store(0, Ordering::Relaxed);
		let accepted = auth.complete_two_factor(&challenge.0, &codes[0], TokenOptions::default()).await?;
		assert_eq!(auth.authenticate_token(&accepted.token).await?.map(|account| account.id), Some(user.id.clone()));
		assert!(matches!(auth.complete_two_factor(&challenge.0, &codes[1], TokenOptions::default()).await, Err(AuthError::TwoFactorExpired)));
		audit_record(&auth, &user, 5, &behavior.labels.confirmed, true).await?;
		assert_eq!(session_count(&auth, &user).await?, initial_sessions + 1);
		assert_eq!(auth.two_factor_status(&user).await?.recovery_codes_left, spec.recovery_code_count - 1);

		let replacement = auth.regenerate_recovery_codes(&user, &codes[1]).await?;
		assert_eq!(replacement.len(), spec.recovery_code_count);
		let refreshed = audit_record(&auth, &user, 6, &behavior.labels.confirmed, true).await?;
		assert_eq!(refreshed.get("confirmedAt")?, confirmed.get("confirmedAt")?);
		behavior.refusal.store(REFUSE_DELETE, Ordering::Relaxed);
		assert!(matches!(auth.disable_two_factor(&user, &replacement[0]).await, Err(AuthError::InvalidInput)));
		audit_record(&auth, &user, 6, &behavior.labels.confirmed, true).await?;
		assert_eq!(auth.two_factor_status(&user).await?.recovery_codes_left, spec.recovery_code_count);
		behavior.refusal.store(0, Ordering::Relaxed);
		auth.disable_two_factor(&user, &replacement[0]).await?;
		assert!(auth.two_factor_record(&user).await?.is_none());
		assert_eq!(behavior.delete_calls.load(Ordering::Relaxed), 2);
		assert_eq!(auth.issue_token_for_password(&spec.identity.email, &spec.identity.password, TokenOptions::default())
			.await?.map(|issued| issued.user.id), Some(user.id));

		let legacy_before = auth.two_factor_record(&legacy_user).await?.ok_or("missing legacy factor")?;
		assert_eq!(legacy_before.get("id")?, Some(&Value::Null));
		let Err(AuthError::TwoFactorRequired(challenge)) = auth.issue_token_for_password(&legacy_email, &spec.identity.password, TokenOptions::default()).await else {
			return Err("the existing account lost its factor after model adoption".into());
		};
		let adopted = auth.complete_two_factor(&challenge.0, &legacy_codes[0], TokenOptions::default()).await?;
		assert_eq!(adopted.user.id, legacy_user.id);
		let legacy_after = auth.two_factor_record(&legacy_user).await?.ok_or("missing adopted factor")?;
		assert!(matches!(legacy_after.get("id")?, Some(Value::Text(id)) if id.len() == 26));
		assert_eq!(legacy_after.get("createdAt")?, Some(&Value::Null));
		assert_eq!(legacy_after.get("confirmedAt")?, Some(&Value::Null));
		assert_eq!(legacy_after.get("auditWrites")?, Some(&Value::Integer(2)));
		Ok(())
	}).await
}
