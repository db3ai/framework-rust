//! Cross-process observations of native async workers; observations never grant job ownership.

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sqlx::{MySql, MySqlConnection, Row};

use super::{ClaimedJob, Queue, QueueError, WorkerOptions, WorkerPool, WorkerReport};

const REPORT_TIMEOUT: Duration = Duration::from_secs(2);
const PRUNE_INTERVAL: Duration = Duration::from_secs(3600);

/// Additive expansion for installed workers. Older binaries can still write their original rows.
pub(super) const EXPAND_SCHEMA: &str = "ALTER TABLE db3_queue_workers
	ADD COLUMN IF NOT EXISTS exclude_queues LONGTEXT NULL,
	ADD COLUMN IF NOT EXISTS processed BIGINT UNSIGNED NOT NULL DEFAULT 0,
	ADD COLUMN IF NOT EXISTS failed BIGINT UNSIGNED NOT NULL DEFAULT 0,
	ADD COLUMN IF NOT EXISTS last_job_at_ms BIGINT NULL";

/// Minimal active delivery reference, excluding job payloads and lease credentials.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct WorkerJobReference {
	/// Durable delivery id, suitable for a separately authorized inspection.
	pub id: String,
	/// Named queue currently consuming one async slot.
	pub queue: String,
}

/// Persisted process observation; a stale heartbeat denotes an offline worker.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerRecord {
	/// Unique identity for this invocation, independent of a reused operating-system pid.
	pub id: String,
	/// Human-readable process instance name.
	pub name: String,
	/// Informational host label; never used as an authentication or claim credential.
	pub hostname: String,
	/// Native process id on the observed host.
	pub pid: u32,
	/// Explicit queue selection admitted by this process, or `*` for discovery.
	pub queues: Vec<String>,
	/// Exact queue names excluded from the configured selection.
	#[serde(default)]
	pub exclude_queues: Vec<String>,
	/// Configured maximum concurrently executing handlers.
	pub concurrency: u32,
	/// Current observations, bounded by the worker's concurrency limit.
	pub active_jobs: Vec<WorkerJobReference>,
	/// One of idle, busy, stopping, stopped or offline.
	pub status: String,
	/// Successful outcomes committed by this pool.
	#[serde(default)]
	pub processed: u64,
	/// Terminal failures recorded by this pool.
	#[serde(default)]
	pub failed: u64,
	/// Last observed attempt completion, in Unix milliseconds.
	#[serde(default)]
	pub last_job_at_ms: Option<i64>,
	/// Database-clock process registration timestamp in Unix milliseconds.
	pub started_at_ms: i64,
	/// Most recent database-clock observation timestamp in Unix milliseconds.
	pub heartbeat_at_ms: i64,
}

/// Locally synchronized active references; no mutex is held across an await.
pub(super) struct Presence {
	id: String,
	name: String,
	hostname: String,
	queues: String,
	exclude_queues: String,
	concurrency: u32,
	active: Arc<Mutex<BTreeMap<String, WorkerJobReference>>>,
	last_job_at_ms: Option<i64>,
	last_prune: Option<Instant>,
	unavailable: bool,
}

/// Removes a reference even when a handler supervisor is cancelled or panics.
pub(super) struct ActiveReference {
	attempt: String,
	active: Arc<Mutex<BTreeMap<String, WorkerJobReference>>>,
}

impl Drop for ActiveReference {
	/// Drops only the local observation; durable job leases remain the queue's responsibility.
	fn drop(&mut self) {
		self.active
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.remove(&self.attempt);
	}
}

impl Presence {
	/// Prepares an invocation identity without acquiring a database connection.
	pub(super) fn new(
		options: &WorkerOptions,
		selection: Option<&WorkerPool>,
		name: Option<&str>,
	) -> Self {
		let id = ulid::Ulid::new().to_string();
		let hostname = std::env::var("HOSTNAME")
			.or_else(|_| std::env::var("COMPUTERNAME"))
			.unwrap_or_else(|_| "unknown".into())
			.chars()
			.take(255)
			.collect::<String>();
		let configured = std::env::var("QUEUE_WORKER_NAME").unwrap_or_default();
		let name = name
			.into_iter()
			.chain([configured.as_str(), "queue-worker"])
			.map(str::trim)
			.find(|name| !name.is_empty())
			.unwrap_or("queue-worker")
			.chars()
			.take(191)
			.collect();
		let queues = if selection.is_some_and(|pool| pool.all) {
			r#"["*"]"#.into()
		} else {
			serde_json::json!(
				selection
					.and_then(|pool| pool.queues.as_ref())
					.unwrap_or(&options.queues)
			)
			.to_string()
		};
		let exclude_queues =
			serde_json::json!(selection.map_or(&[][..], |pool| &pool.exclude)).to_string();
		Self {
			id,
			name,
			hostname,
			queues,
			exclude_queues,
			concurrency: options.concurrency as u32,
			active: Arc::new(Mutex::new(BTreeMap::new())),
			last_job_at_ms: None,
			last_prune: None,
			unavailable: false,
		}
	}

	/// Tracks a claimed slot until its complete supervised future is dropped.
	pub(super) fn track(&self, delivery: &ClaimedJob) -> ActiveReference {
		let attempt = delivery.lease_token.clone();
		self.active
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.insert(
				attempt.clone(),
				WorkerJobReference {
					id: delivery.record.id.clone(),
					queue: delivery.record.queue.clone(),
				},
			);
		ActiveReference {
			attempt,
			active: Arc::clone(&self.active),
		}
	}

	/// Records completion time while the worker report retains the fenced outcome counts.
	pub(super) fn finished(&mut self) {
		self.last_job_at_ms = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.ok()
			.and_then(|duration| i64::try_from(duration.as_millis()).ok());
	}

	/// Refreshes the latest snapshot on the heartbeat or a lifecycle transition. An
	/// unavailable observation table cannot stop claims or change a job's outcome.
	pub(super) async fn heartbeat(
		&mut self,
		queue: &Queue,
		report: &WorkerReport,
		stopping: bool,
		stopped: bool,
	) {
		let active: Vec<_> = self
			.active
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.values()
			.cloned()
			.collect();
		let status = if stopped {
			"stopped"
		} else if stopping {
			"stopping"
		} else if active.is_empty() {
			"idle"
		} else {
			"busy"
		};
		let pool = queue.database().pool();
		let written = tokio::time::timeout(REPORT_TIMEOUT, sqlx::query("INSERT INTO db3_queue_workers
			(id,name,hostname,pid,queues,exclude_queues,concurrency,active_jobs,status,processed,failed,last_job_at_ms,started_at_ms,heartbeat_at_ms)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED),CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED))
			ON DUPLICATE KEY UPDATE active_jobs=VALUES(active_jobs),status=VALUES(status),processed=VALUES(processed),
			failed=VALUES(failed),last_job_at_ms=VALUES(last_job_at_ms),heartbeat_at_ms=VALUES(heartbeat_at_ms)")
			.bind(&self.id).bind(&self.name).bind(&self.hostname).bind(std::process::id()).bind(&self.queues)
			.bind(&self.exclude_queues).bind(self.concurrency).bind(serde_json::json!(active).to_string()).bind(status)
			.bind(report.succeeded).bind(report.failed).bind(self.last_job_at_ms).execute(pool)).await;
		if !matches!(written, Ok(Ok(_))) {
			if !self.unavailable {
				let _ = writeln!(
					std::io::stderr().lock(),
					"[queue] Unable to publish worker presence."
				);
			}
			self.unavailable = true;
			return;
		}
		self.unavailable = false;
		if !stopping
			&& self
				.last_prune
				.is_none_or(|pruned| pruned.elapsed() >= PRUNE_INTERVAL)
		{
			self.last_prune = Some(Instant::now());
			// Retention affects only observations, with no access to deliveries or dedupe keys.
			let _ = tokio::time::timeout(REPORT_TIMEOUT, sqlx::query("DELETE FROM db3_queue_workers WHERE heartbeat_at_ms<CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)-86400000")
				.execute(pool)).await;
		}
	}
}

/// Installs presence metadata under the caller's existing explicit maintenance boundary.
pub(super) async fn initialize(connection: &mut MySqlConnection) -> Result<(), QueueError> {
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS db3_queue_workers (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
		name VARCHAR(191) NOT NULL, hostname VARCHAR(255) NOT NULL, pid INT UNSIGNED NOT NULL,
		queues LONGTEXT NOT NULL, concurrency INT UNSIGNED NOT NULL, active_jobs LONGTEXT NOT NULL,
		status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		started_at_ms BIGINT NOT NULL, heartbeat_at_ms BIGINT NOT NULL,
		KEY ix_worker_heartbeat (heartbeat_at_ms)
	) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
	)
	.execute(&mut *connection)
	.await?;
	sqlx::query(EXPAND_SCHEMA).execute(connection).await?;
	Ok(())
}

impl Queue {
	/// Reads at most 500 recent native worker observations, marking stale invocations offline.
	///
	/// This is an administrative primitive: authorize callers before exposing host names and pids.
	/// A heartbeat is informational and cannot authorize completion or renew a delivery lease.
	pub async fn worker_records(
		&self,
		stale_after: Duration,
	) -> Result<Vec<WorkerRecord>, QueueError> {
		let _permit = self
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let stale_ms = super::store::duration_ms(stale_after)?;
		let rows = sqlx::query::<MySql>("SELECT *,CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED) AS observed_at_ms FROM db3_queue_workers WHERE heartbeat_at_ms>=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)-86400000 ORDER BY started_at_ms DESC,id DESC LIMIT 500").fetch_all(self.database().executor()).await?;
		rows.into_iter()
			.map(|row| {
				let heartbeat: i64 = row.try_get("heartbeat_at_ms")?;
				let observed: i64 = row.try_get("observed_at_ms")?;
				let mut status: String = row.try_get_unchecked("status")?;
					if status != "stopped" && observed.saturating_sub(heartbeat).max(0) as u64 > stale_ms {
					status = "offline".into();
				}
				Ok(WorkerRecord {
					id: row.try_get_unchecked("id")?,
					name: row.try_get("name")?,
					hostname: row.try_get("hostname")?,
					pid: row.try_get("pid")?,
					queues: serde_json::from_str(&row.try_get::<String, _>("queues")?)
						.map_err(|error| QueueError::Definition(error.to_string()))?,
					exclude_queues: serde_json::from_str(
						row.try_get::<Option<String>, _>("exclude_queues")?
							.as_deref()
							.unwrap_or("[]"),
					)
					.map_err(|error| QueueError::Definition(error.to_string()))?,
					concurrency: row.try_get("concurrency")?,
					active_jobs: serde_json::from_str(&row.try_get::<String, _>("active_jobs")?)
						.map_err(|error| QueueError::Definition(error.to_string()))?,
					status,
					processed: row.try_get("processed")?,
					failed: row.try_get("failed")?,
					last_job_at_ms: row.try_get("last_job_at_ms")?,
					started_at_ms: row.try_get("started_at_ms")?,
					heartbeat_at_ms: heartbeat,
				})
			})
			.collect()
	}
}
