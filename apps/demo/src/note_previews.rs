//! Owner-scoped Notes results produced through the optional Redis worker pool.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use db3_app::db::{ActiveRecord, Value as FieldValue};
use db3_app::http::{Method, Request, Response, Router, path_parameters};
use db3_app::queue::redis_backend::{
	Attempt, Completion, Envelope, Job, Outcome, RedisQueueDriver, RedisQueueOptions, RedisWorker,
	Selection, Snapshot, WorkerOptions,
};
use db3_app::queue::{Cancellation, ProcessStatus, Queue, WorkerCommand};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use tokio::task::JoinSet;

use super::{
	DemoResult, DemoServices, note_routes,
	provider_routes::{error, response},
	queued_note_agent::NOTE_SERIALIZATION_MODEL,
};

const QUEUE: &str = "notes-previews";
const JOB: &str = "notes.preview";
const RECENT_FAILURES: usize = 50;
const REQUEST: &str = "notes.preview.request";

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct PreviewScope {
	owner_id: String,
	note_id: String,
}

/// Holds the owner and optional saved constructor in its received representation.
struct PreviewInput<'a> {
	scope: PreviewScope,
	request: Option<SavedRequest<'a>>,
}

/// Lets the serializer validate numbers that the queue couldn't convert to a JSON value.
enum SavedRequest<'a> {
	Parsed(&'a Value),
	Raw(&'a RawValue),
}

struct PreviewRequest {
	owner: String,
	note: Arc<ActiveRecord>,
}

impl PreviewRequest {
	/// Rebuilds the request from its saved scope and the record loaded by the serializer.
	fn from_state(state: RuntimeValue) -> Result<Self, SerializationError> {
		if let RuntimeValue::Object(values) = state {
			if let (
				Some(RuntimeValue::Json(Value::String(owner))),
				Some(RuntimeValue::Record(note)),
			) = (values.get("ownerId"), values.get("note"))
			{
				if values.len() == 2 && note_routes::valid_id(owner) {
					return Ok(Self {
						owner: owner.clone(),
						note: Arc::clone(note),
					});
				}
			}
		}
		Err(SerializationError::new("invalid_value", "$.state"))
	}
}

impl Serializable for PreviewRequest {
	/// Exports the owner and canonical record reference without copying note contents.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(RuntimeValue::Object(
			[
				("ownerId".into(), json!(self.owner).into()),
				("note".into(), RuntimeValue::Record(Arc::clone(&self.note))),
			]
			.into(),
		))
	}
}

/// Binds preview routes and their worker to the demo's application services.
pub struct NotePreviews {
	services: Arc<DemoServices>,
	driver: Arc<RedisQueueDriver>,
	workers: usize,
	serializer: Serializer,
}

impl NotePreviews {
	/// Opens the optional queue from the demo's server-only configuration.
	pub async fn open_configured(services: Arc<DemoServices>) -> DemoResult<Option<Arc<Self>>> {
		let endpoint = std::env::var("DB3_NOTES_QUEUE_URL").unwrap_or_default();
		let prefix = std::env::var("DB3_NOTES_QUEUE_PREFIX").unwrap_or_default();
		let (endpoint, prefix) = (endpoint.trim(), prefix.trim());
		if endpoint.is_empty() && prefix.is_empty() {
			return Ok(None);
		}
		if endpoint.is_empty()
			|| prefix.is_empty()
			|| prefix.len() > 200
			|| !prefix
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
		{
			return Err("the Notes queue requires a Redis URL and an application prefix".into());
		}
		let count = std::env::var("DB3_NOTES_QUEUE_WORKERS").unwrap_or_default();
		let count = count.trim();
		let workers = if count.is_empty() {
			2
		} else {
			count
				.parse::<usize>()
				.ok()
				.filter(|value| *value <= 64 && count.bytes().all(|byte| byte.is_ascii_digit()))
				.ok_or("DB3_NOTES_QUEUE_WORKERS must be an integer from 0 to 64")?
		};
		Ok(Some(Self::open(services, endpoint, prefix, workers).await?))
	}

	/// Opens the named operator namespace and uses the command's pool capacities.
	pub async fn open_operator(
		services: Arc<DemoServices>,
		endpoint: &str,
		prefix: &str,
	) -> DemoResult<Arc<Self>> {
		Self::open(services, endpoint, prefix, 0).await
	}

	/// Connects one driver shared by the role's routes or supervised pools.
	async fn open(
		services: Arc<DemoServices>,
		endpoint: &str,
		prefix: &str,
		workers: usize,
	) -> DemoResult<Arc<Self>> {
		let serializer = Serializer::default();
		serializer
			.registry
			.register::<PreviewRequest>(REQUEST, PreviewRequest::from_state)?;
		serializer
			.registry
			.register_model(NOTE_SERIALIZATION_MODEL, Arc::clone(&services.model))?;
		let driver = Arc::new(
			RedisQueueDriver::connect(endpoint, prefix, RedisQueueOptions::default()).await?,
		);
		Ok(Arc::new(Self {
			services,
			driver,
			workers,
			serializer,
		}))
	}

	/// Mounts submission and status routes on the existing authenticated demo host.
	pub fn mount(self: &Arc<Self>, router: &mut Router, origin: &str) -> DemoResult {
		for (method, path) in [
			(Method::Post, "/api/notes/:id/previews"),
			(Method::Get, "/api/notes/:id/previews/:preview"),
		] {
			let service = Arc::clone(self);
			let origin = origin.to_owned();
			router.route(method, path, move |request, host| {
				let service = Arc::clone(&service);
				let origin = origin.clone();
				async move {
					if request.method == Method::Post
						&& request.headers.get("origin") != Some(&origin)
					{
						return Ok(error(403, "Request origin is not allowed."));
					}
					let params = path_parameters(&host).unwrap_or_default();
					let result = service
						.handle(
							&request,
							params.get("id").map(String::as_str),
							params.get("preview").map(String::as_str),
						)
						.await;
					Ok(result.unwrap_or_else(|_| error(503, "Preview service unavailable.")))
				}
			})?;
		}
		Ok(())
	}

	/// Starts the configured worker pool, or leaves a producer-only process serving HTTP.
	pub async fn run(self: &Arc<Self>, stop: &Cancellation) -> DemoResult {
		if self.workers == 0 {
			return Ok(());
		}
		let worker = self.worker(WorkerOptions {
			selection: Selection {
				names: vec![QUEUE.into()],
				..Default::default()
			},
			concurrency: self.workers,
			..Default::default()
		})?;
		worker.run(stop).await?;
		Ok(())
	}

	/// Drives verified console pools or one immediately available preview with the installed handler.
	pub async fn run_console(
		self: &Arc<Self>,
		command: WorkerCommand,
		stop: &Cancellation,
		recorded: Queue,
	) -> DemoResult {
		let mut workers = Vec::with_capacity(command.pools.len());
		for pool in command.pools {
			let label = pool.label();
			let interval = pool.interval.unwrap_or(std::time::Duration::from_secs(1));
			let count = pool.max_jobs_per_tick;
			let mut worker = self
				.worker(WorkerOptions {
					selection: Selection {
						names: pool.queues.unwrap_or_default(),
						all: pool.all,
						exclude: pool.exclude,
					},
					concurrency: pool.concurrency,
					..Default::default()
				})?
				.with_max_jobs_per_tick(count);
			super::workspace_summary::register_redis(&mut worker, recorded.clone(), Arc::clone(&self.services.model))?;
			if pool.stagger {
				worker = worker.with_startup_spread(interval);
			}
			if command.verbose || command.once {
				worker.on_processed(print_attempt);
			}
			if command.verbose {
				worker = worker.with_tick_observer(|count| {
					println!("[queue] Worker reached the per-tick limit of {count} deliveries.")
				});
			}
			workers.push((label, interval, count, worker));
		}
		if command.once {
			let (label, _, _, worker) = workers.pop().ok_or("a worker pool is required")?;
			if worker.run_once(stop).await?.is_none() && !stop.is_cancelled() {
				println!("[queue] No jobs available on {label:?}.");
			}
			return Ok(());
		}
		let mut active = JoinSet::new();
		for (label, interval, count, worker) in workers {
			println!(
				"[queue] Worker started for {label:?} (worker {:?}, interval {}ms, max {count} jobs/tick).",
				command.name,
				interval.as_millis()
			);
			let stop = stop.clone();
			active.spawn(async move { worker.run(&stop).await });
		}
		let mut result = Ok(());
		while let Some(joined) = active.join_next().await {
			stop.cancel();
			result = result.and(
				joined
					.map_err(|error| -> Box<dyn std::error::Error + Send + Sync> {
						Box::new(error)
					})
					.and_then(|outcome| outcome.map_err(Into::into)),
			);
		}
		result
	}

	/// Registers the same renderer and receipt publisher for every worker role.
	fn worker(self: &Arc<Self>, options: WorkerOptions) -> DemoResult<RedisWorker> {
		let mut worker = RedisWorker::new(Arc::clone(&self.driver), options)?;
		let service = Arc::clone(self);
		worker.register_raw_data(JOB, move |job| {
			let service = Arc::clone(&service);
			async move { service.render(&job).await }
		})?;
		let service = Arc::clone(self);
		worker.on_result_committed(move |job| {
			let service = Arc::clone(&service);
			async move { service.publish_ready(&job).await }
		});
		Ok(worker)
	}

	/// Releases Redis transport resources after the host drains admitted work.
	pub async fn close(&self) {
		self.driver.close().await;
	}

	/// Sends a receipt invalidation after the queue atomically completed the current lease.
	async fn publish_ready(&self, job: &Job) {
		let Some(scope) = preview_scope(job.payload()) else {
			return;
		};
		let Some(publisher) = self.services.sockets.get().or_else(|| {
			self.services
				.realtime_relay
				.get()
				.and_then(|relay| relay.publisher.as_ref())
		}) else {
			return;
		};
		if publisher
			.publish(
				&format!("note:{}", scope.note_id),
				"preview.ready",
				json!({"previewId":job.id()}),
			)
			.await
			.is_err()
		{
			let _ = self.services.log.write(
				db3_app::logging::Level::Warn,
				"Could not publish committed Notes preview result",
				Default::default(),
			);
		}
	}

	/// Rechecks the note's owner before producing a receipt with a bounded excerpt.
	async fn render(&self, job: &Job) -> Outcome {
		let Some(PreviewInput { scope, request }) = preview_input(job.payload()) else {
			return Outcome::Failed("Invalid preview request.".into());
		};
		let note = if let Some(wire) = request {
			let database = &self.services.database;
			let result = match wire {
				SavedRequest::Parsed(value) => self.serializer.deserialize::<PreviewRequest>(value, database).await,
				SavedRequest::Raw(raw) => self.serializer.deserialize_json::<PreviewRequest>(raw.get().as_bytes(), database).await,
			};
			let restored = match result {
				Ok(request) => request,
				Err(error) if error.code == "active_record_not_found" => {
					return Outcome::Failed("Note not found.".into());
				}
				Err(error) if error.code == "active_record_restore_failed" => {
					return Outcome::Retry("Preview service unavailable.".into());
				}
				Err(_) => return Outcome::Failed("Invalid preview request.".into()),
			};
			if restored.owner != scope.owner_id
				|| restored.note.get("id").ok().flatten()
					!= Some(&FieldValue::Text(scope.note_id.clone()))
			{
				return Outcome::Failed("Invalid preview request.".into());
			}
			if restored.note.get("owner").ok().flatten()
				!= Some(&FieldValue::Text(scope.owner_id.clone()))
			{
				return Outcome::Failed("Note not found.".into());
			}
			restored.note.to_json()
		} else {
			match note_routes::find(&self.services, &scope.owner_id, &scope.note_id).await {
				Ok(Some(note)) => note.to_json(),
				Ok(None) => return Outcome::Failed("Note not found.".into()),
				Err(_) => return Outcome::Retry("Preview service unavailable.".into()),
			}
		};
		let (Some(title), Some(body)) = (note["title"].as_str(), note["body"].as_str()) else {
			return Outcome::Failed("Note contents are invalid.".into());
		};
		let excerpt: String = body.chars().take(160).collect();
		Outcome::Success(Some(Completion {
			ttl: Duration::from_secs(600),
			value: json!({
				"title": title, "excerpt": excerpt, "bodyBytes": body.len(),
			}),
		}))
	}

	/// Checks session and note ownership before dispatching a job or inspecting its outcome.
	async fn handle(
		&self,
		request: &Request,
		note: Option<&str>,
		preview: Option<&str>,
	) -> DemoResult<Response> {
		let Some(user) = self.services.viewer(request).await? else {
			return Ok(error(401, "Please sign in."));
		};
		let Some(note) = note.filter(|note| note_routes::valid_id(note)) else {
			return Ok(error(400, "Invalid note ID."));
		};
		if preview.is_some_and(|id| !valid_delivery_id(id)) {
			return Ok(error(400, "Invalid preview ID."));
		}
		let Some(record) = note_routes::find(&self.services, &user.id, note).await? else {
			return Ok(error(404, "Note not found."));
		};
		let scope = PreviewScope {
			owner_id: user.id,
			note_id: note.into(),
		};
		if request.method == Method::Post {
			let wire = self.serializer.serialize(&PreviewRequest {
				owner: scope.owner_id.clone(),
				note: Arc::new(record),
			})?;
			let payload = Envelope::new(
				JOB,
				json!({
					"ownerId":scope.owner_id,"noteId":scope.note_id,"request":wire,
				}),
				3,
			)?;
			let id = self
				.driver
				.push(QUEUE, &payload, Duration::ZERO, None)
				.await?;
			return Ok(response(202, json!({"id": id, "status": "queued"})));
		}
		let Some(id) = preview else {
			return Ok(error(400, "Invalid preview ID."));
		};
		let receipt = match self.driver.inspect(id).await? {
			Some(Snapshot::Queued(payload)) if preview_scope(&payload).as_ref() == Some(&scope) => {
				json!({"id": id, "status": "queued"})
			}
			Some(Snapshot::Succeeded(payload, value))
				if preview_scope(&payload).as_ref() == Some(&scope) =>
			{
				json!({"id": id, "status": "succeeded", "preview": value})
			}
			None if self
				.driver
				.failed_jobs(RECENT_FAILURES)
				.await?
				.into_iter()
				.find(|failed| failed.id == id)
				.and_then(|failed| preview_scope(&failed.payload))
				.as_ref() == Some(&scope) =>
			{
				json!({"id": id, "status": "failed"})
			}
			_ => return Ok(error(404, "Preview not found.")),
		};
		Ok(response(200, receipt))
	}
}

/// Reports the observed lease result without logging the preview payload.
fn print_attempt(result: Attempt) {
	let Attempt {
		job,
		id,
		queue,
		status,
	} = result;
	match status {
		ProcessStatus::Succeeded => println!("[queue] Processed {job}#{id} on {queue:?}."),
		_ => println!("[queue] {job}#{id} on {queue:?}: {status:?}."),
	}
}

/// Validates the durable job type and two scope references before trusting either.
fn preview_scope(envelope: &Envelope) -> Option<PreviewScope> {
	preview_input(envelope).map(|input| input.scope)
}

/// Reads scope even if the optional constructor must be restored from original JSON text.
fn preview_input(envelope: &Envelope) -> Option<PreviewInput<'_>> {
	let value = envelope.value();
	if value["job"].as_str() != Some(JOB) {
		return None;
	}
	let (scope, request) = if let Some(raw) = envelope.raw_data() {
		let fields: HashMap<String, &RawValue> = serde_json::from_str(raw.get()).ok()?;
		let scope = PreviewScope {
			owner_id: serde_json::from_str(fields.get("ownerId")?.get()).ok()?,
			note_id: serde_json::from_str(fields.get("noteId")?.get()).ok()?,
		};
		(scope, fields.get("request").map(|&wire| SavedRequest::Raw(wire)))
	} else {
		let data = &value["data"];
		(PreviewScope::deserialize(data).ok()?, data.get("request").map(SavedRequest::Parsed))
	};
	(note_routes::valid_id(&scope.owner_id) && note_routes::valid_id(&scope.note_id))
		.then_some(PreviewInput { scope, request })
}

/// Accepts the bounded decimal IDs assigned by the Redis driver.
fn valid_delivery_id(id: &str) -> bool {
	!id.is_empty()
		&& id.len() <= 19
		&& !id.starts_with('0')
		&& id.bytes().all(|byte| byte.is_ascii_digit())
}
