//! Namespace discovery and bounded queue inspection for operators.

use std::collections::{BTreeSet, HashSet};

use serde_json::{Value, value::RawValue};

use crate::queue::FailureSummary;

use super::{
	invalid_record, script, scripts_generated as scripts, Envelope, Failure, QueueError,
	RedisQueueDriver, Stored,
};

const BATCH: usize = 100;

/// An active job or its successful receipt, without access to reservation ownership.
pub enum Snapshot {
	/// The job is pending, delayed or currently being processed.
	Queued(Envelope),
	/// The worker completed and returned a retained result.
	Succeeded(Envelope, Value),
}

impl RedisQueueDriver {
	/// Reads pending work or its receipt atomically. The caller authorizes access to the envelope.
	pub async fn inspect(&self, id: &str) -> Result<Option<Snapshot>, QueueError> {
		let state: Option<(String, Vec<u8>)> = self
			.command(
				script(
					scripts::INSPECT,
					&[self.key(&format!("result:{id}")), self.key("jobs")],
				)
				.arg(id),
			)
			.await?;
		let Some((status, raw)) = state else {
			return Ok(None);
		};
		match status.as_str() {
			"queued" => {
				let job = Stored::read(&raw)?;
				Ok(Some(Snapshot::Queued(job.payload)))
			}
			"succeeded" => {
				let (job, result): (Stored, Value) = match serde_json::from_slice(&raw) {
					Ok(receipt) => receipt,
					Err(_) => {
						let (saved, result): (&RawValue, Value) =
							serde_json::from_slice(&raw).map_err(|_| invalid_record())?;
						(Stored::read(saved.get().as_bytes())?, result)
					}
				};
				Ok(Some(Snapshot::Succeeded(job.payload, result)))
			}
			_ => Err(invalid_record()),
		}
	}

	/// Discovers queues with ready, delayed or reserved jobs inside this namespace.
	pub async fn queue_names(&self) -> Result<Vec<String>, QueueError> {
		let prefix = self.key("queues:");
		let pattern = scan_pattern(&prefix);
		let mut cursor = 0_u64;
		let mut names = BTreeSet::new();
		loop {
			let (next, keys): (u64, Vec<String>) = self
				.command(
					redis::cmd("SCAN")
						.arg(cursor)
						.arg("MATCH")
						.arg(&pattern)
						.arg("COUNT")
						.arg(BATCH),
				)
				.await?;
			for key in keys {
				if let Some((name, state)) = key
					.strip_prefix(&prefix)
					.and_then(|key| key.rsplit_once(':'))
				{
					if !name.is_empty() && matches!(state, "ready" | "delayed" | "reserved") {
						names.insert(name.to_owned());
					}
				}
			}
			if next == 0 {
				return Ok(names.into_iter().collect());
			}
			cursor = next;
		}
	}

	/// Checks active and chained handler names during maintenance with producers stopped.
	pub async fn has_pending_jobs(
		&self,
		prefix: &str,
		except: &[String],
	) -> Result<bool, QueueError> {
		let mut cursor = 0_u64;
		let except: HashSet<&str> = except.iter().map(String::as_str).collect();
		loop {
			let (next, entries): (u64, Vec<String>) = self
				.command(
					redis::cmd("HSCAN")
						.arg(self.key("jobs"))
						.arg(cursor)
						.arg("COUNT")
						.arg(BATCH),
				)
				.await?;
			for record in entries.iter().skip(1).step_by(2) {
				let stored = Stored::read(record.as_bytes())?;
				if needs_handler(stored.payload.value(), prefix, &except) {
					return Ok(true);
				}
			}
			if next == 0 {
				return Ok(false);
			}
			cursor = next;
		}
	}

	/// Lists recent terminal failures, newest first and bounded to 500.
	pub async fn failed_jobs(&self, limit: usize) -> Result<Vec<Failure>, QueueError> {
		self.failure_batch(0, if limit == 0 { BATCH } else { limit.min(500) })
			.await
	}

	/// Projects recent Redis failures into the shared operator response.
	pub async fn failure_summaries(&self, limit: usize) -> Result<Vec<FailureSummary>, QueueError> {
		self.failed_jobs(limit).await?.into_iter().map(|failure| {
			let envelope = failure.payload.value();
			let job = envelope.get("job").and_then(Value::as_str).ok_or_else(invalid_record)?;
			let attempts = envelope.get("maxTries").and_then(Value::as_u64)
				.and_then(|count| u32::try_from(count).ok()).ok_or_else(invalid_record)?;
			let stamp = chrono::DateTime::parse_from_rfc3339(&failure.failed_at)
				.map_err(|_| invalid_record())?.to_utc()
				.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
			Ok(FailureSummary::new(failure.id, failure.connection, failure.queue, job.to_owned(),
				attempts, &failure.exception, stamp))
		}).collect()
	}

	/// Looks up a specific retained failure in bounded batches.
	pub async fn failed_job(&self, id: &str) -> Result<Option<Failure>, QueueError> {
		for offset in (0..).step_by(BATCH) {
			let failures = self.failure_batch(offset, BATCH).await?;
			let last = failures.len() < BATCH;
			if let Some(failure) = failures.into_iter().find(|failure| failure.id == id) {
				return Ok(Some(failure));
			}
			if last {
				return Ok(None);
			}
		}
		Ok(None)
	}

	/// Bounds the amount of failure data loaded into each normal Redis command.
	async fn failure_batch(&self, offset: usize, count: usize) -> Result<Vec<Failure>, QueueError> {
		let raw: Vec<String> = self
			.command(
				redis::cmd("LRANGE")
					.arg(self.key("failed"))
					.arg(offset)
					.arg(offset + count - 1),
			)
			.await?;
		raw.iter()
			.map(|record| serde_json::from_str(record).map_err(|_| invalid_record()))
			.collect()
	}
}

/// Escapes glob metacharacters so literal namespaces remain exact prefixes.
fn scan_pattern(prefix: &str) -> String {
	let mut pattern = String::with_capacity(prefix.len() + 1);
	for character in prefix.chars() {
		if matches!(character, '\\' | '[' | ']' | '*' | '?') {
			pattern.push('\\')
		}
		pattern.push(character);
	}
	pattern.push('*');
	pattern
}

/// Inspects declared job names without traversing application-owned data.
fn needs_handler(job: &Value, prefix: &str, except: &HashSet<&str>) -> bool {
	job.get("job")
		.and_then(Value::as_str)
		.is_some_and(|name| name.starts_with(prefix) && !except.contains(name))
		|| job
			.get("chained")
			.and_then(Value::as_array)
			.is_some_and(|jobs| {
				jobs.iter()
					.any(|child| needs_handler(child, prefix, except))
			})
}
