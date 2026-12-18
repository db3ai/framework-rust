//! Account-neutral recovery admission and the Notes demo's private file transport.

use super::recovery_mail::RecoveryMailer;
use super::{DemoResult, DemoServices};
use db3_app::apps::{AppPath, JobDefinition};
use db3_app::auth::AuthError;
use db3_app::db::Database;
use db3_app::mail::Mail;
use db3_app::queue::{DispatchRequest, JobContext, JobOutcome};
use db3_app::security::Security;
use serde::Deserialize;
use serde_json::json;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

pub(super) const QUEUE: &str = "notes-recovery";
/// The versioned recovery job shared by maintenance, web and worker roles.
pub(super) const JOB: &str = "recovery-delivery";

/// Application-owned transport for Notes password recovery.
#[derive(Clone)]
pub struct RecoveryTransport(Arc<RecoveryTarget>);

enum RecoveryTarget {
	File(PathBuf),
	Mail(RecoveryMailer),
}

impl RecoveryTransport {
	/// Configures the original private JSON outbox.
	pub fn file(directory: impl Into<PathBuf>) -> Self {
		Self(Arc::new(RecoveryTarget::File(directory.into())))
	}

	/// Configures a fixed provider, application key and browser origin for private mail recovery.
	pub fn mail(
		provider: String,
		sender: Mail,
		from: String,
		cipher: Security,
		browser: &url::Url,
	) -> DemoResult<Self> {
		if !matches!(provider.as_str(), "resend" | "mailgun") || from.is_empty() {
			return Err("the Notes recovery mail transport requires a provider and sender".into());
		}
		if !matches!(browser.scheme(), "http" | "https") || !matches!(browser.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")) {
			return Err("the Notes recovery demo requires a local development origin".into());
		}
		let links = db3_app::url::UrlGenerator::new(
			&db3_app::url::UrlOptions {
				base_url: Some(browser.origin().ascii_serialization()),
				..Default::default()
			},
			&db3_app::config::Config::default(),
		)?;
		let reset_url = links.to("/auth/recovery.html#reset")?;
		Ok(Self(Arc::new(RecoveryTarget::Mail(RecoveryMailer {
			provider,
			sender,
			from,
			cipher,
			reset_url,
		}))))
	}

	/// Returns the provider identity persisted in jobs for this mode.
	pub(super) fn provider(&self) -> Option<&str> {
		match self.0.as_ref() {
			RecoveryTarget::File(_) => None,
			RecoveryTarget::Mail(mail) => Some(&mail.provider),
		}
	}

	/// Verifies private storage before admission for the file mode.
	pub(super) async fn prepare(self) -> DemoResult<Self> {
		if let RecoveryTarget::File(path) = self.0.as_ref() {
			open_outbox(path).await?;
		}
		Ok(self)
	}
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RecoveryRequest {
	pub email: String,
}

/// Version-one workload with optional provider admission for delivery by mail.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryJob {
	email: String,
	receipt: Option<String>,
	provider: Option<String>,
}

/// Canonicalizes an ordinary mailbox using the portable Notes request limits.
pub(super) fn address(input: &str) -> Option<String> {
	let value = input.trim().to_lowercase();
	let (local, domain) = value.split_once('@')?;
	let (left, right) = domain.split_once('.')?;
	(!local.is_empty()
		&& !left.is_empty()
		&& !right.is_empty()
		&& !domain.contains('@')
		&& value.len() <= 255
		&& !value.chars().any(char::is_whitespace))
	.then_some(value)
}

/// Validates the local transport before admitting requests.
#[cfg(unix)]
pub(super) async fn open_outbox(directory: &Path) -> DemoResult<PathBuf> {
	let mut builder = tokio::fs::DirBuilder::new();
	builder.recursive(true).mode(0o700);
	builder.create(directory).await?;
	let metadata = tokio::fs::symlink_metadata(directory).await?;
	if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
		return Err("the Notes recovery outbox must be a private directory".into());
	}
	Ok(directory.to_path_buf())
}

/// Installs recovery admission storage during the Notes maintenance operation.
pub(super) async fn install_cooldowns(database: &Database) -> DemoResult {
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS notes_recovery_admissions (
		id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
		next_at TIMESTAMP(3) NULL DEFAULT NULL,
		INDEX (next_at)
	) ENGINE=InnoDB",
	)
	.execute(database.executor())
	.await?;
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS notes_recovery_deliveries (
			id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			deadline_at DATETIME(3) NOT NULL,
			sealed TEXT NULL,
			settled BOOLEAN NOT NULL DEFAULT 0,
			INDEX (deadline_at)
		) ENGINE=InnoDB",
	)
	.execute(database.executor())
	.await?;
	Ok(())
}

/// Requires permission checks for any host that enables the file transport.
#[cfg(not(unix))]
pub(super) async fn open_outbox(_directory: &Path) -> DemoResult<PathBuf> {
	Err("the Notes recovery outbox requires POSIX file permissions".into())
}

/// Commits one delivery and its address cooldown together before resolving an account.
pub(super) async fn accept(
	services: &DemoServices,
	email: String,
	provider: Option<&str>,
) -> DemoResult {
	let queue = services.queue()?;
	// Failed dispatch must leave the address eligible and concurrent deliveries must share the committed cooldown.
	let mut transaction = services.database.pool().begin().await?;
	sqlx::query(
		"INSERT INTO notes_recovery_admissions (id) VALUES (SHA2(?,256)) ON DUPLICATE KEY UPDATE id=id",
	)
	.bind(&email)
	.execute(&mut *transaction)
	.await?;
	let accepted = sqlx::query(
		"UPDATE notes_recovery_admissions SET next_at=CURRENT_TIMESTAMP(3)+INTERVAL 5 MINUTE
		WHERE id=SHA2(?,256) AND (next_at IS NULL OR next_at<=CURRENT_TIMESTAMP(3))",
	)
	.bind(&email)
	.execute(&mut *transaction)
	.await?
	.rows_affected();
	if accepted != 0 {
		let mut data = json!({"email":email});
		if let Some(provider) = provider {
			let receipt = Ulid::new().to_string();
			sqlx::query(
				"INSERT INTO notes_recovery_deliveries (id,deadline_at,settled)
				VALUES (?,UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,0)",
			)
			.bind(&receipt)
			.execute(&mut *transaction)
			.await?;
			data["receipt"] = json!(receipt);
			data["provider"] = json!(provider);
		}
		let mut request =
			DispatchRequest::new(AppPath::new("demo")?, format!("demo.{JOB}"), 1, data);
		request.queue = QUEUE.into();
		queue
			.dispatch_in_transaction(&mut transaction, request)
			.await?;
	}
	transaction.commit().await?;
	if accepted != 0 {
		queue.notify_committed().await;
	}
	Ok(())
}

/// Registers the private recovery transport in the same installed runtime as other Notes jobs.
pub(super) fn job(services: Arc<DemoServices>, transport: RecoveryTransport) -> JobDefinition {
	let transport = Arc::new(transport);
	JobDefinition::new(JOB, 1).handle(move |context| {
		let services = Arc::clone(&services);
		let transport = Arc::clone(&transport);
		async move {
			match deliver(&services, &transport, context).await {
				Ok(()) => JobOutcome::Success,
				Err(_) => JobOutcome::Retry("The private Notes recovery delivery failed.".into()),
			}
		}
	})
}

/// Checks the delivery mode committed on admission and uses that exact transport.
async fn deliver(
	services: &DemoServices,
	transport: &RecoveryTransport,
	context: JobContext,
) -> DemoResult {
	let id = Ulid::from_string(&context.delivery.record.id)?;
	let input: RecoveryJob = serde_json::from_value(context.delivery.record.data)?;
	if address(&input.email).as_deref() != Some(input.email.as_str()) {
		return Err("invalid Notes recovery job".into());
	}
	sqlx::query(
		"DELETE FROM notes_recovery_admissions
		WHERE next_at<=CURRENT_TIMESTAMP(3) ORDER BY next_at LIMIT 64",
	)
	.execute(services.database.executor())
	.await?;
	match (
		transport.0.as_ref(),
		input.receipt.as_deref(),
		input.provider.as_deref(),
	) {
		(RecoveryTarget::Mail(mail), Some(receipt), Some(provider))
			if provider == mail.provider =>
		{
			if Ulid::from_string(receipt).is_err() {
				return Err("invalid Notes recovery receipt".into());
			}
			mail.deliver(services, &input.email, receipt).await
		}
		(RecoveryTarget::File(directory), None, None) => {
			deliver_file(services, directory, &input.email, id).await
		}
		_ => Err("the Notes recovery transport for this job is unavailable".into()),
	}
}

/// Resolves the account and publishes one protected file for the original recovery transport.
async fn deliver_file(
	services: &DemoServices,
	directory: &Path,
	email: &str,
	id: Ulid,
) -> DemoResult {
	let destination = directory.join(format!("{id}.json"));
	match tokio::fs::symlink_metadata(&destination).await {
		Ok(_) => return Ok(()),
		Err(error) if error.kind() == io::ErrorKind::NotFound => (),
		Err(error) => return Err(error.into()),
	}
	let Some(user) = services.auth.find_by_email(email).await? else {
		return Ok(());
	};
	let proof = match services.auth.create_password_reset_token(&user).await {
		Ok(proof) if proof.user.email == email => proof,
		Ok(_) | Err(AuthError::Unauthenticated) => return Ok(()),
		Err(error) => return Err(error.into()),
	};
	let message = json!({"to":proof.user.email,"token":proof.token,"expiresAt":proof.expires_at});
	write_message(directory, &destination, &serde_json::to_vec(&message)?).await
}

/// Makes a complete receipt visible atomically and preserves it on replay.
async fn write_message(directory: &Path, destination: &Path, message: &[u8]) -> DemoResult {
	let temporary = directory.join(format!(".{}.tmp", Ulid::new()));
	let mut options = tokio::fs::OpenOptions::new();
	options.write(true).create_new(true);
	#[cfg(unix)]
	options.mode(0o600);
	let mut file = options.open(&temporary).await?;
	let result = async {
		file.write_all(message).await?;
		file.flush().await?;
		match tokio::fs::hard_link(&temporary, destination).await {
			Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
			_ => Ok(()),
		}
	}
	.await;
	let cleanup = tokio::fs::remove_file(&temporary).await;
	result?;
	cleanup?;
	Ok(())
}
