//! Durable Redis and Valkey queue storage with the shared db3 reservation protocol.

mod batch;
mod cancel;
mod inspect;
mod replay;
mod scripts_generated;
mod transport;
mod wait;
mod worker;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{SecondsFormat, Utc};
use indexmap::IndexMap;
use redis::Cmd;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, json, value::RawValue};

use crate::uuid::new_v4 as token;

use super::{Queue, QueueError};
use scripts_generated as scripts;

pub use batch::BatchRequest;
pub use inspect::Snapshot;
pub use replay::RetryOptions;
pub use transport::{RedisQueueDriver, RedisQueueOptions};
pub use wait::Selection;
pub use worker::{Attempt, Completion, Outcome, RedisWorker, WorkerOptions};

/// The portable job envelope, including application data and optional framework metadata.
#[derive(Clone, Deserialize)]
#[serde(transparent)]
pub struct Envelope(Value, #[serde(skip)] Option<Box<RawValue>>);

impl Envelope {
	/// Creates the envelope for a new named job with its attempt limit.
	pub fn new(name: &str, data: Value, max_tries: u32) -> Result<Self, QueueError> {
		Self::from_json(json!({
			"uuid": token(), "displayName": name, "job": name, "maxTries": max_tries, "data": data,
		}))
	}
	/// Accepts a portable envelope and retains metadata used by peer runtimes.
	pub fn from_json(value: Value) -> Result<Self, QueueError> {
		let envelope = Self(value, None);
		envelope.validate()?;
		Ok(envelope)
	}
	/// Validates the broker fields while treating separately retained raw data as present.
	fn validate(&self) -> Result<(), QueueError> {
		let value = &self.0;
		if !value
			.get("job")
			.and_then(Value::as_str)
			.is_some_and(valid_label)
			|| !value
				.get("uuid")
				.and_then(Value::as_str)
				.is_some_and(valid_label)
			|| value
				.get("maxTries")
				.and_then(Value::as_u64)
				.unwrap_or_default()
				== 0 || value.get("data").is_none()
		{
			return Err(QueueError::Definition("invalid Redis job envelope".into()));
		}
		Ok(())
	}
	/// Reads job metadata and ordinary JSON data. A null placeholder accompanies raw data.
	pub fn value(&self) -> &Value {
		&self.0
	}
	/// Returns the original application data when it could not be decoded into a JSON value.
	/// A handler registered for raw data must validate this input before acting on it.
	pub fn raw_data(&self) -> Option<&RawValue> {
		self.1.as_deref()
	}
	/// Recovers application data separately when the broker metadata is still readable.
	fn from_saved(raw: &RawValue) -> serde_json::Result<Self> {
		match serde_json::from_str(raw.get()) {
			Ok(value) => Ok(Self(value, None)),
			Err(error) => {
				let fields: IndexMap<String, &RawValue> = serde_json::from_str(raw.get())?;
				let data = fields.get("data").copied().ok_or(error)?;
				let mut metadata = Map::with_capacity(fields.len());
				for (key, field) in fields {
					let value = if key == "data" { Value::Null } else { serde_json::from_str(field.get())? };
					metadata.insert(key, value);
				}
				Ok(Self(Value::Object(metadata), Some(data.to_owned())))
			}
		}
	}
}

impl Serialize for Envelope {
	/// Reproduces saved data in terminal receipts and explicit operator replays.
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		let Some(data) = self.raw_data() else {
			return self.0.serialize(serializer);
		};
		let fields = self.0.as_object().expect("saved envelope has broker fields");
		let mut object = serializer.serialize_map(Some(fields.len()))?;
		for (key, value) in fields {
			if key == "data" {
				object.serialize_entry(key, data)?;
			} else {
				object.serialize_entry(key, value)?;
			}
		}
		object.end()
	}
}

/// One attempt, retaining the private reservation identity until it is settled.
pub struct Job {
	id: String,
	queue: String,
	attempts: u32,
	payload: Envelope,
	token: String,
}

impl Job {
	/// Identifies the durable queue entry.
	pub fn id(&self) -> &str {
		&self.id
	}
	/// Names the queue from which the job was claimed.
	pub fn queue(&self) -> &str {
		&self.queue
	}
	/// Counts attempts consumed by this delivery, including the current attempt.
	pub fn attempts(&self) -> u32 {
		self.attempts
	}
	/// Returns the job exactly as it was submitted.
	pub fn payload(&self) -> &Envelope {
		&self.payload
	}

	/// Identifies the broker reservation for the SQL run fence without exposing it to callers.
	pub(crate) fn reservation_token(&self) -> &str {
		&self.token
	}
}

/// A terminal failure retained for inspection and replay by operators.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Failure {
	/// Driver-generated durable job identity.
	pub id: String,
	/// Stored connection type.
	pub connection: String,
	/// Queue which processed the job.
	pub queue: String,
	/// Original portable envelope.
	#[serde(deserialize_with = "read_failed_envelope")]
	pub payload: Envelope,
	/// Application-owned failure diagnostic.
	pub exception: String,
	/// Terminal failure time in ISO 8601 format.
	pub failed_at: String,
}

#[derive(Deserialize)]
struct Stored<P = Envelope> {
	queue: String,
	payload: P,
}

impl Stored {
	/// Reads ordinary jobs directly and retains unreadable application data for fenced settlement.
	fn read(bytes: &[u8]) -> Result<Self, QueueError> {
		serde_json::from_slice(bytes)
			.or_else(|_| {
				let stored: Stored<&RawValue> = serde_json::from_slice(bytes)?;
				Ok(Self { queue: stored.queue, payload: Envelope::from_saved(stored.payload)? })
			})
			.map_err(|_: serde_json::Error| invalid_record())
	}
}

/// Retains the original application data when reading a failed job for inspection or replay.
fn read_failed_envelope<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Envelope, D::Error> {
	let raw = Box::<RawValue>::deserialize(deserializer)?;
	Envelope::from_saved(&raw).map_err(serde::de::Error::custom)
}

/// Encodes the fields consumed by existing Redis queue peers and reservation scripts.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DispatchRecord<'a> {
	queue: &'a str,
	attempts: u32,
	payload: &'a Envelope,
	created_at: f64,
	available_at: f64,
	reserved_at: Option<f64>,
}

impl RedisQueueDriver {
	/// Publishes an ordinary envelope, retaining it first when its name is registered as a run.
	pub async fn push_named(
		&self, runs: &Queue, queue: &str, envelope: Envelope, delay: Duration,
		created_at: Option<SystemTime>,
	) -> Result<String, QueueError> {
		let _permit = runs.runtime().enter().map_err(|error| QueueError::Runtime(error.to_string()))?;
		if envelope.raw_data().is_some() {
			return Err(QueueError::Definition("named job data must be representable as JSON".into()));
		}
		let kind = envelope.0["job"].as_str().ok_or_else(|| QueueError::Definition("invalid Redis job name".into()))?;
		if let Some(run) = runs.prepare_named_run(kind, &envelope.0["data"])? {
			let tenant = run.tenant_id.clone();
			let id = runs.create_job_run(run).await?;
			return self.push_recorded(runs, &tenant, &id, queue, envelope, delay, created_at).await;
		}
		self.push(queue, &envelope, delay, created_at).await
	}

	/// Commits the retained run's generation before publishing its portable reference.
	/// The saved run owns the registered job name and payload. The envelope supplies the retry policy.
	pub async fn push_recorded(
		&self, runs: &Queue, tenant: &str, id: &str, queue: &str, mut envelope: Envelope,
		delay: Duration, created_at: Option<SystemTime>,
	) -> Result<String, QueueError> {
		let _permit = runs.runtime().enter().map_err(|error| QueueError::Runtime(error.to_string()))?;
		let (kind, reference) = runs.reserve_broker_run(tenant, id).await?;
		envelope.0["job"] = json!(&kind);
		envelope.0["displayName"] = json!(&kind);
		envelope.0["data"] = json!(&reference);
		envelope.1 = None;
		match self.push(queue, &envelope, delay, created_at).await {
			Ok(delivery) => Ok(delivery),
			Err(error) => {
				runs.fail_broker_publish(&reference, &error).await?;
				Err(error)
			}
		}
	}

	/// Accepts a job and notifies blocked consumers atomically with durable storage.
	pub async fn push(
		&self,
		queue: &str,
		payload: &Envelope,
		delay: Duration,
		created_at: Option<SystemTime>,
	) -> Result<String, QueueError> {
		let (raw, available) = dispatch_record(queue, payload, delay, created_at)?;
		self.command(
			script(
				scripts::PUSH,
				&[
					self.key("ids"),
					self.key("jobs"),
					self.queue_key(queue, "ready"),
					self.queue_key(queue, "delayed"),
					self.key("wake"),
				],
			)
			.arg(raw.as_slice())
			.arg(delay.as_secs_f64())
			.arg(available)
			.arg(queue),
		)
		.await
	}

	/// Leases the next ready or expired job, returning None if no job is eligible.
	pub async fn claim(&self, queue: &str, duration: Duration) -> Result<Option<Job>, QueueError> {
		if !valid_label(queue) {
			return Err(QueueError::Definition("invalid Redis queue name".into()));
		}
		let duration = lease_seconds(duration)?;
		let token = token();
		let reply: Option<(String, Vec<u8>, u32)> = self
			.command(
				script(
					scripts::CLAIM,
					&[
						self.queue_key(queue, "ready"),
						self.queue_key(queue, "delayed"),
						self.queue_key(queue, "reserved"),
						self.key("jobs"),
						self.key("claims"),
					],
				)
				.arg(&token)
				.arg(duration),
			)
			.await?;
		let Some((id, raw, attempts)) = reply else {
			return Ok(None);
		};
		let stored = Stored::read(&raw)?;
		if stored.queue != queue || attempts == 0 || id.is_empty() {
			return Err(invalid_record());
		}
		stored.payload.validate().map_err(|_| invalid_record())?;
		Ok(Some(Job {
			id,
			queue: stored.queue,
			attempts,
			payload: stored.payload,
			token,
		}))
	}

	/// Renews a live reservation and reports whether the attempt still owns it.
	pub async fn renew(&self, job: &Job, duration: Duration) -> Result<bool, QueueError> {
		self.command(
			self.transition(job, scripts::TOUCH, &[])
				.arg(lease_seconds(duration)?),
		)
		.await
	}

	/// Reschedules a job after a failed attempt.
	pub async fn release(&self, job: &Job, delay: Duration) -> Result<bool, QueueError> {
		self.reschedule(job, delay, 0).await
	}

	/// Reschedules a job and refunds the current attempt.
	pub async fn defer(&self, job: &Job, delay: Duration) -> Result<bool, QueueError> {
		self.reschedule(job, delay, 1).await
	}

	/// Removes a successfully processed job when its reservation is still live.
	pub async fn complete(&self, job: &Job) -> Result<bool, QueueError> {
		self.settle(job, b"", b"", 0, None).await
	}

	/// Publishes bounded JSON with a lifetime only if the same reservation completes.
	pub async fn complete_with_result(
		&self,
		job: &Job,
		result: &Value,
		ttl: Duration,
	) -> Result<bool, QueueError> {
		self.complete_delivery(job, None, Some((result, ttl))).await
	}

	/// Completes an owned delivery with its prepared successor and optional result.
	async fn complete_delivery(
		&self, job: &Job, successor: Option<&[u8]>, receipt: Option<(&Value, Duration)>,
	) -> Result<bool, QueueError> {
		if let Some((result, ttl)) = receipt {
			let ttl = i64::try_from(ttl.as_millis()).ok().filter(|value| *value > 0).ok_or_else(|| {
				QueueError::Definition("Redis job result requires a positive lifetime".into())
			})?;
			let raw = serde_json::to_vec(result).map_err(|_| invalid_record())?;
			if raw.len() > 256 << 10 {
				return Err(QueueError::Definition("Redis job result exceeds the serialized size limit".into()));
			}
			return self.settle(job, b"", &raw, ttl, successor).await;
		}
		self.settle(job, b"", b"", 0, successor).await
	}

	/// Persists terminal diagnostics using the original job envelope.
	pub async fn fail(&self, job: &Job, reason: &str) -> Result<bool, QueueError> {
		let failure = Failure {
			id: job.id.clone(),
			connection: "redis".into(),
			queue: job.queue.clone(),
			payload: job.payload.clone(),
			exception: reason.into(),
			failed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
		};
		let raw = serde_json::to_vec(&failure).map_err(|_| invalid_record())?;
		self.settle(job, &raw, b"", 0, None).await
	}

	/// Atomically applies a future score and broadcasts the updated deadline.
	async fn reschedule(&self, job: &Job, delay: Duration, credit: u8) -> Result<bool, QueueError> {
		if delay.as_secs() > 365 * 86_400 {
			return Err(QueueError::Definition(
				"invalid Redis queue retry delay".into(),
			));
		}
		self.command(
			self.transition(
				job,
				scripts::RELEASE,
				&[self.queue_key(&job.queue, "delayed"), self.key("wake")],
			)
			.arg(delay.as_secs_f64())
			.arg(credit)
			.arg(&job.queue),
		)
		.await
	}

	/// Settles the current lease with any successor and returns whether it committed.
	async fn settle(
		&self,
		job: &Job,
		failure: &[u8],
		result: &[u8],
		ttl_ms: i64,
		successor: Option<&[u8]>,
	) -> Result<bool, QueueError> {
		let mut keys = vec![self.key("jobs"), self.key("failed"), self.key(&format!("result:{}", job.id)), self.key("results")];
		if successor.is_some() {
			keys.extend([self.key("ids"), self.queue_key(job.queue(), "ready"), self.key("wake")]);
		}
		let mut command = self.transition(job, scripts::SETTLE, &keys);
		command.arg(failure).arg(result).arg(ttl_ms);
		if let Some(successor) = successor {
			return match self.command(command.arg(successor).arg(job.queue())).await? {
				redis::Value::BulkString(id) if !id.is_empty() => Ok(true),
				redis::Value::Int(0) => Ok(false),
				_ => Err(invalid_record()),
			};
		}
		self.command(&command).await
	}

	/// Packs the ownership arguments in the common order for every transition.
	fn transition(&self, job: &Job, source: &str, keys: &[String]) -> Cmd {
		let mut all = vec![self.key("claims"), self.queue_key(&job.queue, "reserved")];
		all.extend_from_slice(keys);
		let mut command = script(source, &all);
		command.arg(&job.id).arg(&job.token);
		command
	}

	/// Addresses a namespace-wide queue key.
	fn key(&self, suffix: &str) -> String {
		format!("{}:{suffix}", self.prefix)
	}
	/// Addresses a single queue state inside the namespace.
	fn queue_key(&self, queue: &str, state: &str) -> String {
		self.key(&format!("queues:{queue}:{state}"))
	}
}

/// Encodes the portable record used for a direct dispatch or an admitted successor.
fn dispatch_record(
	queue: &str, payload: &Envelope, delay: Duration, created_at: Option<SystemTime>,
) -> Result<(Vec<u8>, f64), QueueError> {
	if !valid_label(queue) || delay.as_secs() > 365 * 86_400 {
		return Err(QueueError::Definition("invalid Redis queue dispatch".into()));
	}
	let created = created_at.unwrap_or_else(SystemTime::now).duration_since(UNIX_EPOCH)
		.map_err(|_| QueueError::Definition("queue creation time precedes the Unix epoch".into()))?.as_secs_f64();
	let available = created + delay.as_secs_f64();
	let raw = serde_json::to_vec(&DispatchRecord {
		queue, attempts: 0, payload, created_at: created, available_at: available, reserved_at: None,
	}).map_err(|_| invalid_record())?;
	if raw.len() > 256 << 10 {
		return Err(QueueError::Definition("Redis queue job exceeds the serialized size limit".into()));
	}
	Ok((raw, available))
}

/// Binds script keys separately from values to match the server's atomic transition contract.
fn script(source: &str, keys: &[String]) -> Cmd {
	let mut command = redis::cmd("EVAL");
	command.arg(source).arg(keys.len()).arg(keys);
	command
}

/// Restricts protocol labels to bounded nonempty text.
fn valid_label(value: &str) -> bool {
	!value.is_empty() && value.len() <= 240 && value.trim() == value && !value.contains('\0')
}

/// Validates a reservation duration before sending commands to Redis.
fn lease_seconds(duration: Duration) -> Result<f64, QueueError> {
	if duration.is_zero() || duration > Duration::from_secs(86_400) {
		return Err(QueueError::Definition(
			"invalid Redis queue lease duration".into(),
		));
	}
	Ok(duration.as_secs_f64())
}

/// Formats corrupt storage failures without embedding application data.
fn invalid_record() -> QueueError {
	QueueError::Corrupt("Redis queue record".into())
}
