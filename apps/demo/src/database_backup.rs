//! Notes owns the MariaDB dump, private archive and integrity receipt.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat};
use db3_app::apps::JobDefinition;
use db3_app::db::{BackupNotConfigured, Database};
use db3_app::queue::JobOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::MySqlPool;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use ulid::Ulid;

use crate::DemoResult;

pub(super) const JOB: &str = "database-backup";

/// Immutable identity shared with the TypeScript and Go Notes workers.
#[derive(Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct BackupIdentity {
	version: u8,
	id: String,
	created_at: String,
	trigger: String,
	database: String,
	path: String,
}

/// The identity and the integrity evidence for the published SQL.
#[derive(Deserialize, Serialize)]
struct BackupManifest {
	#[serde(flatten)]
	identity: BackupIdentity,
	size: u64,
	sha256: String,
}

/// An exclusive private stage removed when a dump is interrupted.
struct BackupStage(PathBuf);

impl BackupStage {
	/// Creates the private stage with its cleanup owner armed before returning.
	async fn create(directory: &Path) -> DemoResult<Self> {
		let path = directory.join(format!(".pending-{}", Ulid::new()));
		Ok(tokio::task::spawn_blocking(move || -> io::Result<Self> {
			let mut builder = std::fs::DirBuilder::new();
			#[cfg(unix)]
			{
				use std::os::unix::fs::DirBuilderExt;
				builder.mode(0o700);
			}
			builder.create(&path)?;
			Ok(Self(path))
		}).await??)
	}
}

impl Drop for BackupStage {
	/// Releases files created by this attempt after success, failure or cancellation.
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

/// Installs the app's policy on the pool used by the ordinary Notes runtime.
pub(super) fn configure(database: &Database) {
	let (Some(directory), Some(options)) = (std::env::var_os("DB3_NOTES_BACKUP_DIR"), std::env::var_os("DB3_NOTES_BACKUP_CLIENT_FILE")) else {
		return;
	};
	if directory.is_empty() || options.is_empty() {
		return;
	}
	let pool = database.pool().clone();
	database.set_backup_handler(Arc::new(move |metadata| {
		let pool = pool.clone();
		let directory = PathBuf::from(&directory);
		let options = PathBuf::from(&options);
		Box::pin(async move {
			let manifest = backup_notes(pool, &directory, &options, metadata).await?;
			Ok(serde_json::to_value(manifest)?)
		})
	}));
}

/// Delegates a versioned SQL job to the configured database service.
pub(super) fn job() -> JobDefinition {
	JobDefinition::new(JOB, 1).handle(|context| async move {
		let Some(metadata) = context.delivery.record.data.as_object().cloned() else {
			return JobOutcome::Fail("invalid Notes database backup request".into());
		};
		let database = match context.app.db().await {
			Ok(database) => database,
			Err(error) => return JobOutcome::Retry(error.to_string()),
		};
		let result = tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => return JobOutcome::Cancelled,
			result = database.backup(metadata) => result,
		};
		match result {
			Ok(_) => JobOutcome::Success,
			Err(error) if error.is::<BackupNotConfigured>()
				|| error.downcast_ref::<io::Error>().is_some_and(|error| error.kind() == io::ErrorKind::InvalidData) => {
				JobOutcome::Fail(error.to_string())
			}
			Err(error) => JobOutcome::Retry(error.to_string()),
		}
	})
}

/// Resolves the connected schema and validates the fields used in file and command paths.
async fn backup_notes(pool: MySqlPool, directory: &Path, options: &Path, metadata: Map<String, Value>) -> DemoResult<BackupManifest> {
	let id = metadata.get("backupId").and_then(Value::as_str).unwrap_or_default();
	let created_at = metadata.get("createdAt").and_then(Value::as_str).unwrap_or_default();
	let trigger = metadata.get("trigger").and_then(Value::as_str).unwrap_or_default();
	if !Ulid::from_string(id).is_ok_and(|value| value.to_string() == id)
		|| !DateTime::parse_from_rfc3339(created_at).is_ok_and(|stamp| {
			stamp.to_utc().to_rfc3339_opts(SecondsFormat::Millis, true) == created_at
		})
		|| !matches!(trigger, "manual" | "schedule")
	{
		return Err(invalid_backup("invalid Notes database backup request").into());
	}
	let database: String = sqlx::query_scalar("SELECT DATABASE()").fetch_one(&pool).await?;
	let mut bytes = database.bytes();
	if database.len() > 64 || !bytes.next().is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
		|| !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
	{
		return Err(invalid_backup("invalid Notes database name for backup").into());
	}
	let identity = BackupIdentity {
		version: 1, id: id.into(), created_at: created_at.into(), trigger: trigger.into(),
		database, path: format!("{id}/database.sql"),
	};
	publish_backup(directory, options, identity).await
}

/// Publishes the dump and manifest by renaming one complete directory.
async fn publish_backup(directory: &Path, options: &Path, identity: BackupIdentity) -> DemoResult<BackupManifest> {
	let target = directory.join(&identity.id);
	if let Some(previous) = read_backup(&target, &identity).await? {
		return Ok(previous);
	}
	let mut builder = fs::DirBuilder::new();
	#[cfg(unix)]
	builder.mode(0o700);
	builder.recursive(true).create(directory).await?;
	let stage = BackupStage::create(directory).await?;
	let output = stage.0.join("database.sql");
	write_dump(options, &identity.database, &output).await?;
	let (size, sha256) = dump_digest(output).await?;
	if size == 0 {
		return Err("could not verify the Notes database dump".into());
	}
	let manifest = BackupManifest { identity, size, sha256 };
	let mut file = private_file(&stage.0.join("manifest.json")).await?;
	file.write_all(&serde_json::to_vec(&manifest)?).await?;
	file.flush().await?;
	drop(file);
	if let Err(error) = fs::rename(&stage.0, &target).await {
		return read_backup(&target, &manifest.identity).await?.ok_or_else(|| error.into());
	}
	Ok(manifest)
}

/// Runs the operator-configured MariaDB client without a shell or exposed diagnostics.
async fn write_dump(options: &Path, database: &str, output: &Path) -> DemoResult {
	let mut defaults = std::ffi::OsString::from("--defaults-file=");
	defaults.push(options);
	let file = private_file(output).await?.into_std().await;
	let status = Command::new("mariadb-dump")
		.arg(defaults)
		.args(["--single-transaction", "--quick", "--skip-lock-tables", "--no-tablespaces",
			"--hex-blob", "--default-character-set=utf8mb4", database])
		.stdin(Stdio::null()).stdout(Stdio::from(file)).stderr(Stdio::null())
		.kill_on_drop(true).status().await;
	if !status.is_ok_and(|status| status.success()) {
		return Err("could not create the Notes database dump".into());
	}
	Ok(())
}

/// Opens an exclusive file beneath the stage with owner-only permissions.
async fn private_file(path: &Path) -> io::Result<fs::File> {
	let mut options = fs::OpenOptions::new();
	#[cfg(unix)]
	options.mode(0o600);
	options.write(true).create_new(true).open(path).await
}

/// Verifies the saved identity and stream digest before accepting a replay.
async fn read_backup(target: &Path, expected: &BackupIdentity) -> DemoResult<Option<BackupManifest>> {
	let raw = match fs::read(target.join("manifest.json")).await {
		Ok(raw) => raw,
		Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
		Err(error) => return Err(error.into()),
	};
	let manifest: BackupManifest = serde_json::from_slice(&raw)
		.map_err(|_| invalid_backup("the completed Notes backup failed verification"))?;
	if &manifest.identity != expected {
		return Err(invalid_backup("Notes backup ID is already bound to a different request").into());
	}
	let matches_dump = match dump_digest(target.join("database.sql")).await {
		Ok((size, sha256)) => size > 0 && size == manifest.size && sha256 == manifest.sha256,
		Err(error) if error.downcast_ref::<io::Error>()
			.is_some_and(|cause| cause.kind() == io::ErrorKind::NotFound) => false,
		Err(error) => return Err(error),
	};
	if !matches_dump {
		return Err(invalid_backup("the completed Notes backup failed verification").into());
	}
	Ok(Some(manifest))
}

/// Hashes the file in a blocking I/O task with bounded memory.
async fn dump_digest(path: PathBuf) -> DemoResult<(u64, String)> {
	Ok(tokio::task::spawn_blocking(move || -> io::Result<_> {
		let mut input = File::open(path)?;
		let mut hash = Sha256::new();
		let size = io::copy(&mut input, &mut hash)?;
		Ok((size, format!("{:x}", hash.finalize())))
	}).await??)
}

/// Marks metadata and published integrity errors as terminal for the queue.
fn invalid_backup(message: &'static str) -> io::Error {
	io::Error::new(io::ErrorKind::InvalidData, message)
}
