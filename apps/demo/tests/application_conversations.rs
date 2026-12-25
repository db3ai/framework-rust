//! The shared Notes conversation contract through the demo's real router and AI store.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use db3_app::ai::{
	AiError, AiFuture, CallContext, ErrorKind, InputItem, Provider, ProviderRequest,
	ModelImage, ModelPrice, PricingCatalog, ProviderResponse, TokenUsage, ToolCall,
};
use db3_app::http::{Method, Response, Router, StreamingRequest};
use db3_app::queue::{ProcessStatus, Worker, WorkerOptions};
use db3_demo::DemoApplication;
use futures_util::{FutureExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::{
	body, request,
	support::{TestDatabase, TestResult},
};

pub(super) const ORIGIN: &str = "http://127.0.0.1:3002";

#[derive(Deserialize)]
struct Turn {
	message: String,
	reply: String,
}

#[derive(Deserialize)]
struct Failure {
	message: String,
}

#[derive(Deserialize)]
struct QueuedTurns {
	first: Turn,
	followup: Turn,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StopTurns {
	active: String,
	pending: String,
	late_reply: String,
	resume: Turn,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Steering {
	prompt: String,
	inline: String,
	late: String,
	answer: String,
	followup_reply: String,
	image: NoteImage,
	late_image: NoteImage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NoteImage {
	name: String,
	mime_type: String,
	bytes: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConversationFixture {
	note: Value,
	other_note: Value,
	first: Turn,
	failure: Failure,
	followup: Turn,
	usage: ConversationUsage,
	queued: QueuedTurns,
	stop: StopTurns,
	steering: Steering,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureCounts {
	input_tokens: u64,
	output_tokens: u64,
	total_tokens: u64,
	cached_tokens: u64,
	reasoning_tokens: u64,
	cache_write_tokens: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixturePrice {
	input: f64,
	output: f64,
	cached_input: f64,
}

#[derive(Deserialize)]
struct ConversationUsage {
	model: String,
	tokens: FixtureCounts,
	price: FixturePrice,
	empty: Value,
	failed: Value,
	one: Value,
	two: Value,
	unpriced: Value,
}

/// Matches the context projection independently of the cost of the last provider call.
fn measured_context(usage: &ConversationUsage) -> Value {
	json!({"model":usage.model,"windowTokens":null,"inputTokens":usage.tokens.input_tokens,
		"status":"measured","compactions":0})
}

#[derive(Default)]
struct ProviderGate {
	entered: Notify,
	released: Notify,
}

impl ProviderGate {
	/// Coordinates HTTP steering with the exact provider call without a time-based race.
	async fn wait(&self) {
		self.entered.notify_one();
		self.released.notified().await;
	}
}

struct FixtureProvider {
	fixture: ConversationFixture,
	prices: PricingCatalog,
	calls: AtomicUsize,
	started: Notify,
	tool_gate: ProviderGate,
	answer_gate: ProviderGate,
}

impl Provider for FixtureProvider {
	/// Identifies local fixture requests independently from any live connector.
	fn id(&self) -> &str {
		"notes-fixture"
	}

	/// Uses a fixed provider model identity across the restart.
	fn model(&self) -> &str {
		&self.fixture.usage.model
	}

	/// Bases the follow-up on the restored answer and the failed user's prompt.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			self.calls.fetch_add(1, Ordering::SeqCst);
			let data = &self.fixture;
			let last_user = request.input.iter().rev().find(|item| user_text(item).is_some());
			let latest = last_user.and_then(user_text);
			if latest == Some(data.stop.active.as_str()) {
				self.started.notify_one();
				tokio::time::timeout(Duration::from_secs(14), context.cancellation.cancelled())
					.await
					.map_err(|_| {
						AiError::new(ErrorKind::Timeout, "The test provider timed out.")
					})?;
				return Ok(self.answer(data.stop.late_reply.clone()));
			}
			if latest == Some(data.stop.resume.message.as_str()) {
				assert!(!request.input.iter().any(
					|item| matches!(item,InputItem::Message{content,..} if content==&data.stop.late_reply)
				));
				return Ok(self.answer(data.stop.resume.reply.clone()));
			}
			let steering = &data.steering;
			if latest == Some(steering.prompt.as_str()) {
				assert_model_image(last_user);
				assert!(request.tools.iter().any(|tool| tool.name == "read_saved_note"));
				self.tool_gate.wait().await;
				let mut response = self.answer(String::new());
				response.tool_calls.push(ToolCall { id: "read-note".into(), name: "read_saved_note".into(), arguments: json!({}) });
				return Ok(response);
			}
			if latest == Some(steering.inline.as_str()) {
				assert_model_image(last_user);
				let output = request.input.iter().position(|item| matches!(item, InputItem::ToolResult{output, ..} if output == &data.note));
				assert_eq!(output.map(|index| index + 2), Some(request.input.len()));
				assert_eq!(request.input.iter().filter(|item| user_text(item)==Some(&steering.inline)).count(), 1);
				assert!(!request.input.iter().any(|item| user_text(item)==Some(&steering.late)));
				self.answer_gate.wait().await;
				return Ok(self.answer(steering.answer.clone()));
			}
			if latest == Some(steering.late.as_str()) {
				assert_model_image(last_user);
				assert!(request.input.iter().any(|item| matches!(item, InputItem::Message{role,content} if role=="assistant" && content==&steering.answer)));
				return Ok(self.answer(steering.followup_reply.clone()));
			}
			if latest == Some(data.queued.first.message.as_str()) || latest == Some(data.queued.followup.message.as_str()) {
				assert!(request.tools.iter().any(|tool| tool.name == "read_saved_note"));
				return self.queued_reply(request);
			}
			assert!(request
				.instructions
				.contains(data.note["title"].as_str().unwrap()));
			assert!(request
				.instructions
				.contains(data.note["body"].as_str().unwrap()));
			let text = match latest {
				Some(message) if message == data.first.message => {
					assert_model_image(last_user);
					&data.first.reply
				}
				Some(message) if message == data.failure.message => {
					return Err(AiError::new(
						ErrorKind::Request,
						"Simulated provider refusal.",
					))
				}
				Some(message) if message == data.followup.message => {
					assert!(request.input.iter().any(|item| matches!(item, InputItem::Message { role, content } if role == "assistant" && content == &data.first.reply)));
					assert!(request.input.iter().any(|item| matches!(item, InputItem::Message { role, content } if role == "user" && content == &data.failure.message)));
					assert_model_image(request.input.iter().find(|item| user_text(item) == Some(data.first.message.as_str())));
					&data.followup.reply
				}
				_ => {
					return Err(AiError::new(
						ErrorKind::InvalidOutput,
						"Unexpected fixture request.",
					))
				}
			};
			Ok(self.answer(text.clone()))
		})
	}
}

/// Reads plain and attachment-bearing user messages at the actual provider boundary.
fn user_text(item: &InputItem) -> Option<&str> {
	match item {
		InputItem::Message { role, content } if role == "user" => Some(content),
		InputItem::UserFiles { content, .. } => Some(content),
		_ => None,
	}
}

/// Requires the real private raster bytes rendered by the installed media service.
fn assert_model_image(item: Option<&InputItem>) {
	if !cfg!(feature = "image-processing") {
		assert!(matches!(item, Some(InputItem::Message { .. })));
		return;
	}
	let Some(InputItem::UserFiles { images, .. }) = item else {
		panic!("The Notes assistant did not receive the saved image.");
	};
	assert_eq!(images.len(), 1);
	assert_eq!(images[0].media_type, "image/webp");
	assert!(images[0].bytes().len() > 16);
	assert!(ModelImage::matches_signature("image/webp", images[0].bytes()));
}

impl FixtureProvider {
	/// Returns a deterministic text answer without a tool request.
	fn answer(&self, text: String) -> ProviderResponse {
		let counts = &self.fixture.usage.tokens;
		let priced = text != self.fixture.followup.reply;
		let mut usage = TokenUsage {
			input_tokens: Some(counts.input_tokens),
			output_tokens: Some(counts.output_tokens),
			total_tokens: Some(counts.total_tokens),
			cached_tokens: Some(counts.cached_tokens),
			reasoning_tokens: Some(counts.reasoning_tokens),
			cache_write_tokens: Some(counts.cache_write_tokens),
			..Default::default()
		};
		let model = if priced { self.model() } else { "unpriced-fixture-model" };
		usage.provider_reported_cost_usd = self.prices.cost(self.id(), model, &usage, false).cost_usd;
		ProviderResponse {
			text,
			tool_calls: vec![],
			hosted_calls: vec![],
			citations: vec![],
			file_citations: vec![],
			model: model.into(),
			usage,
			provider_response_id: Some(ulid::Ulid::new().to_string()),
		}
	}

	/// Simulates a scoped read before each answer and verifies exact queued history.
	fn queued_reply(&self, request: &ProviderRequest) -> Result<ProviderResponse, AiError> {
		let data = &self.fixture;
		let latest = request
			.input
			.iter()
			.rposition(|item| matches!(item,InputItem::Message{role,..} if role=="user"))
			.ok_or_else(|| AiError::new(ErrorKind::InvalidOutput, "Queued question is missing."))?;
		let InputItem::Message {
			content: question, ..
		} = &request.input[latest]
		else {
			unreachable!()
		};
		let (answer, number) = if question == &data.queued.first.message {
			assert!(!request.input.iter().any(
				|item| matches!(item,InputItem::Message{content,..} if content==&data.queued.followup.message)
			));
			(&data.queued.first.reply, 1)
		} else {
			assert_eq!(question, &data.queued.followup.message);
			assert!(request.input[..latest]
				.iter()
				.any(|item| matches!(item,InputItem::Message{role,content}
				if role=="assistant" && content==&data.queued.first.reply)));
			(&data.queued.followup.reply, 2)
		};
		let saved = request.input[latest + 1..]
			.iter()
			.find_map(|item| match item {
				InputItem::ToolResult { output, .. } => Some(output),
				_ => None,
			});
		let (text, tool_calls) = match saved {
			Some(note) => {
				assert_eq!(note, &data.note);
				(answer.clone(), vec![])
			}
			None => (
				String::new(),
				vec![ToolCall {
					id: format!("notes-tool-{number}"),
					name: "read_saved_note".into(),
					arguments: json!({}),
				}],
			),
		};
		Ok(ProviderResponse {
			text,
			tool_calls,
			hosted_calls: vec![],
			citations: vec![],
			file_citations: vec![],
			model: self.model().into(),
			usage: TokenUsage::default(),
			provider_response_id: Some(ulid::Ulid::new().to_string()),
		})
	}
}

/// Compares the actual owned HTTP projection with the versioned fixture.
async fn check_usage(app: &DemoApplication, routes: &Router, base: &str, owner: &str, id: &str, expected: &Value) {
	let url = format!("{base}/runs/{id}/usage");
	let response = routes.dispatch(request(Method::Get, &url, Some(owner), None), Arc::clone(&app.host)).await;
	assert_eq!(response.status, 200, "{}", body(&response));
	let mut expected = expected.clone();
	expected["requestId"] = json!(id);
	assert_eq!(body(&response), expected);
}

/// Verifies scope denial, a retained failed prompt and replay after a new host.
#[tokio::test]
async fn shared_notes_conversation_survives_restart() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let source =
		tokio::fs::read(std::path::PathBuf::from(root).join("fixtures/notes-conversations.json"))
			.await?;
	let fixture: ConversationFixture = serde_json::from_slice(&source)?;
	let price = &fixture.usage.price;
	let mut prices = PricingCatalog::new("notes-usage-v1", "Shared simulated model rates")?;
	prices.insert("notes-fixture", &fixture.usage.model, ModelPrice::new(price.input, Some(price.cached_input), Some(price.output)))?;
	let provider = Arc::new(FixtureProvider {
		fixture,
		prices,
		calls: AtomicUsize::new(0),
		started: Notify::new(),
		tool_gate: ProviderGate::default(),
		answer_gate: ProviderGate::default(),
	});
	let db = TestDatabase::new("notes_chat").await?;
	let directory =
		std::env::temp_dir().join(format!("db3-demo-conversations-{}", ulid::Ulid::new()));
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		let data = &provider.fixture;
		let first =
			DemoApplication::create_with_provider(db.database_url(), &directory, provider.clone())
				.await?;
		application = Some(first);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let signed = routes
			.dispatch(
				request(
					Method::Post,
					"/demo/session/create",
					None,
					Some(json!({"email":"demo@example.test","password":"demo-workspace-password"})),
				),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(signed.status, 200, "{}", body(&signed));
		let owner = signed.headers["set-cookie"]
			.split(';')
			.next()
			.unwrap()
			.to_owned();
		let stranger = app
			.services
			.auth
			.register_with_password(
				"Unrelated reader",
				"conversation-stranger@example.test",
				"fixture-password-123",
				Default::default(),
			)
			.await?;
		let stranger = format!("db3_demo_session={}", stranger.token);
		let note = create_note(app, &routes, &owner, data.note.clone()).await;
		let other = create_note(app, &routes, &owner, data.other_note.clone()).await;
		let path = format!("/api/notes/{note}/conversation");
		let other_path = format!("/api/notes/{other}/conversation");
		let image = upload_note_image(app, &routes, &owner, &path, &data.steering.image).await?;
		if !cfg!(feature = "image-processing") {
			let unavailable = ask(app, &routes, &path, &owner, json!({"message":data.first.message,"files":[image]})).await;
			assert_eq!(unavailable.status, 503, "{}", body(&unavailable));
		}
		let first = ask(
			app,
			&routes,
			&path,
			&owner,
			with_image(json!({"message":data.first.message}), &image),
		)
		.await;
		assert_eq!(first.status, 200, "{}", body(&first));
		let first = body(&first);
		assert_eq!(first["text"], data.first.reply);
		let id = first["conversationId"]
			.as_str()
			.ok_or("missing conversation id")?;
		assert!(ulid::Ulid::from_string(id).is_ok());
		let accepted: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM db3_ai_requests WHERE id=? AND conversation_id=? AND parent_request_id IS NULL AND operation='agents.run' AND status='completed'",
		)
		.bind(first["requestId"].as_str())
		.bind(id)
		.fetch_one(app.services.database.pool())
		.await?;
		assert_eq!(accepted, 1, "reply must identify the durable turn");
		let history = format!("{path}/{id}");
		let first_request = first["requestId"].as_str().ok_or("missing first request id")?;
		check_usage(app, &routes, &history, &owner, first_request, &data.usage.one).await;
		let failure = json!({"conversationId":id,"message":data.failure.message});
		for (url, cookie, status) in [
			(history.clone(), None, 401),
			(history.clone(), Some(stranger.as_str()), 404),
			(format!("{other_path}/{id}"), Some(owner.as_str()), 404),
			(format!("{history}/runs/{first_request}/usage"), None, 401),
			(format!("{history}/runs/{first_request}/usage"), Some(stranger.as_str()), 404),
			(format!("{other_path}/{id}/runs/{first_request}/usage"), Some(owner.as_str()), 404),
		] {
			let response = routes
				.dispatch(
					request(Method::Get, &url, cookie, None),
					Arc::clone(&app.host),
				)
				.await;
			assert_eq!(response.status, status, "{}", body(&response));
		}
		assert_eq!(
			ask(app, &routes, &other_path, &owner, failure.clone())
				.await
				.status,
			404
		);
		assert_eq!(
			ask(app, &routes, &path, &stranger, failure.clone())
				.await
				.status,
			404
		);
		assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
		assert_eq!(ask(app, &routes, &path, &owner, failure).await.status, 502);
		let failed: String = sqlx::query_scalar(
			"SELECT id FROM db3_ai_requests WHERE conversation_id=? AND operation='agents.run' AND status='failed'",
		)
		.bind(id)
		.fetch_one(app.services.database.pool())
		.await?;
		check_usage(app, &routes, &history, &owner, &failed, &data.usage.failed).await;
		drop(routes);
		application.take().unwrap().close().await?;

		application = Some(
			DemoApplication::create_with_provider(db.database_url(), &directory, provider.clone())
				.await?,
		);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		check_usage(app, &routes, &history, &owner, first_request, &data.usage.one).await;
		let next = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"conversationId":id,"message":data.followup.message}),
		)
		.await;
		assert_eq!(next.status, 200, "{}", body(&next));
		let next = body(&next);
		assert_eq!(next["conversationId"], id);
		assert_eq!(next["text"], data.followup.reply);
		assert_ne!(next["requestId"], first["requestId"]);
		check_usage(app, &routes, &history, &owner, next["requestId"].as_str().ok_or("missing resumed request")?, &data.usage.unpriced).await;
		let response = routes
			.dispatch(
				request(Method::Get, &history, Some(&owner), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(response.status, 200, "{}", body(&response));
		assert_eq!(
			body(&response),
			json!({"conversationId":id,"context":measured_context(&data.usage),"messages":[
				with_image(json!({"role":"user","text":data.first.message}), &image),
				{"role":"assistant","text":data.first.reply},
				{"role":"user","text":data.failure.message},
				{"role":"user","text":data.followup.message},
				{"role":"assistant","text":data.followup.reply}
			]})
		);
		assert_eq!(provider.calls.load(Ordering::SeqCst), 3);

		let queue_path=format!("{path}/queue");
		let input=json!({"message":data.queued.first.message});
		let accepted=enqueue(app,&routes,&queue_path,&owner,"notes-first", input.clone()).await;
		assert_eq!(accepted.status,202,"{}",body(&accepted));
		let head=body(&accepted);
		let duplicate=enqueue(app,&routes,&queue_path,&owner,"notes-first",input).await;
		assert_eq!(duplicate.status,202,"{}",body(&duplicate));
		assert_eq!(body(&duplicate),head);
		let rejected=enqueue(app,&routes,&queue_path,&owner,"notes-first",json!({"message":data.queued.followup.message})).await;
		assert_eq!(rejected.status,409,"{}",body(&rejected));
		let id=head["conversationId"].as_str().ok_or("missing queued conversation id")?;
		let accepted=enqueue(app,&routes,&queue_path,&owner,"notes-followup",json!({"conversationId":id,"message":data.queued.followup.message})).await;
		assert_eq!(accepted.status,202,"{}",body(&accepted));
		let follower=body(&accepted);
		assert_eq!(follower["conversationId"],id);
		assert_ne!(follower["requestId"],head["requestId"]);
		assert_ne!(follower["jobId"],head["jobId"]);
		let request_id=head["requestId"].as_str().ok_or("missing queued request id")?;
		let status_path=format!("{path}/{id}/runs/{request_id}");
		check_usage(app, &routes, &format!("{path}/{id}"), &owner, request_id, &data.usage.empty).await;
		let state=routes.dispatch(request(Method::Get,&status_path,Some(&owner),None),Arc::clone(&app.host)).await;
		assert_eq!(state.status,200,"{}",body(&state));
		assert_eq!(body(&state)["status"],"queued");
		assert!(body(&state)["text"].is_null());
		for (url,actor) in [(status_path.clone(),stranger.as_str()),(format!("{other_path}/{id}/runs/{request_id}"),owner.as_str())] {
			assert_eq!(routes.dispatch(request(Method::Get,&url,Some(actor),None),Arc::clone(&app.host)).await.status,404);
		}
		assert_eq!(provider.calls.load(Ordering::SeqCst),3);

		drop(routes);
		application.take().unwrap().close().await?;
		application=Some(DemoApplication::create_with_provider(db.database_url(),&directory,provider.clone()).await?);
		let app=application.as_ref().unwrap();
		let routes=app.router(ORIGIN)?;
		let worker=Worker::new(app.services.queue()?,Arc::clone(&app.host),app.runtime.active_apps().job_handlers()?,WorkerOptions::default())?;
		for _ in 0..2 {
			let completed=worker.run_once().await?.ok_or("no queued agent delivery")?;
			assert!(matches!(completed.status, ProcessStatus::Succeeded),"{:?}",completed.status);
		}
		let follower_id=follower["requestId"].as_str().ok_or("missing follower request id")?;
		let follower_path=format!("{path}/{id}/runs/{follower_id}");
		for (url,receipt,expected) in [(status_path,head,&data.queued.first.reply),(follower_path,follower,&data.queued.followup.reply)] {
			let completed=routes.dispatch(request(Method::Get,&url,Some(&owner),None),Arc::clone(&app.host)).await;
			assert_eq!(completed.status,200,"{}",body(&completed));
			let mut expected_status=receipt;
			expected_status["status"]=json!("completed");
			expected_status["text"]=json!(expected);
			assert_eq!(body(&completed),expected_status);
		}
		assert_eq!(provider.calls.load(Ordering::SeqCst),7);
		// Keep these nested worker and router futures off the parent test's stack.
		Box::pin(verify_stop(app, &routes, &worker, &provider, &path, &other_path, &owner, &stranger)).await?;
		Box::pin(verify_steering(app, &routes, &worker, &provider, &path, &other_path, &owner, &stranger)).await?;
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
	let close = match application.take() {
		Some(application) => application.close().await,
		None => Ok(()),
	};
	let cleanup = db.cleanup().await;
	let files = tokio::fs::remove_dir_all(directory).await;
	close?;
	cleanup?;
	if let Err(error) = files {
		if error.kind() != std::io::ErrorKind::NotFound {
			return Err(error.into());
		}
	}
	match result {
		Ok(result) => result,
		Err(error) => std::panic::resume_unwind(error),
	}
}

/// Stops the active provider and pending turn through HTTP and reopens the conversation.
async fn verify_stop(
	app: &DemoApplication,
	routes: &Router,
	worker: &Worker,
	provider: &FixtureProvider,
	path: &str,
	other_path: &str,
	owner: &str,
	stranger: &str,
) -> TestResult {
	let data = &provider.fixture.stop;
	let queue_path = format!("{path}/queue");
	let question = json!({"message":data.active});
	let accepted = enqueue(
		app,
		routes,
		&queue_path,
		owner,
		"stop-first",
		question.clone(),
	)
	.await;
	assert_eq!(accepted.status, 202, "{}", body(&accepted));
	let head = body(&accepted);
	let id = head["conversationId"]
		.as_str()
		.ok_or("missing stopped conversation id")?;
	let accepted = enqueue(
		app,
		routes,
		&queue_path,
		owner,
		"stop-followup",
		json!({"conversationId":id,"message":data.pending}),
	)
	.await;
	assert_eq!(accepted.status, 202, "{}", body(&accepted));
	let pending = body(&accepted);
	let stopping = format!("{path}/{id}/stop");
	let other_stop = format!("{other_path}/{id}/stop");
	let (processed, stopped) = tokio::time::timeout(Duration::from_secs(12), async {
		tokio::join!(worker.run_once(), async {
			tokio::time::timeout(Duration::from_secs(4), provider.started.notified()).await?;
			let denied = stop_request(app, routes, &other_stop, owner).await;
			assert_eq!(denied.status, 404);
			let denied = stop_request(app, routes, &stopping, stranger).await;
			assert_eq!(denied.status, 404);
			for _ in 0..2 {
				let stopped = stop_request(app, routes, &stopping, owner).await;
				assert_eq!(stopped.status, 204, "{}", body(&stopped));
				assert!(stopped.body.is_empty());
			}
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		})
	})
	.await?;
	stopped?;
	let processed = processed?.ok_or("no active delivery")?;
	assert!(matches!(processed.status, ProcessStatus::Succeeded));
	for receipt in [&head, &pending] {
		let request_id = receipt["requestId"]
			.as_str()
			.ok_or("missing stopped request")?;
		let receipt_path = format!("{path}/{id}/runs/{request_id}");
		let run = routes
			.dispatch(
				request(Method::Get, &receipt_path, Some(owner), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(run.status, 200, "{}", body(&run));
		let mut expected = receipt.clone();
		expected["status"] = json!("cancelled");
		expected["text"] = Value::Null;
		assert_eq!(body(&run), expected);
	}
	let duplicate = enqueue(app, routes, &queue_path, owner, "stop-first", question).await;
	assert_eq!(duplicate.status, 202, "{}", body(&duplicate));
	assert_eq!(body(&duplicate), head);
	let resumed = enqueue(
		app,
		routes,
		&queue_path,
		owner,
		"stop-resume",
		json!({"conversationId":id,"message":data.resume.message}),
	)
	.await;
	assert_eq!(resumed.status, 202, "{}", body(&resumed));
	let resumed = body(&resumed);
	for _ in 0..3 {
		if worker.run_once().await?.is_none() {
			break;
		}
	}
	let request_id = resumed["requestId"]
		.as_str()
		.ok_or("missing resumed request id")?;
	let run = routes
		.dispatch(
			request(
				Method::Get,
				&format!("{path}/{id}/runs/{request_id}"),
				Some(owner),
				None,
			),
			Arc::clone(&app.host),
		)
		.await;
	assert_eq!(run.status, 200, "{}", body(&run));
	assert_eq!(body(&run)["status"], "completed");
	assert_eq!(body(&run)["text"], data.resume.reply);
	assert_eq!(provider.calls.load(Ordering::SeqCst), 9);
	let history = routes
		.dispatch(
			request(Method::Get, &format!("{path}/{id}"), Some(owner), None),
			Arc::clone(&app.host),
		)
		.await;
	assert_eq!(
		body(&history),
		json!({"conversationId":id,"context":measured_context(&provider.fixture.usage),"messages":[
			{"role":"user","text":data.active},
			{"role":"user","text":data.pending},
			{"role":"user","text":data.resume.message},
			{"role":"assistant","text":data.resume.reply}
		]})
	);
	Ok(())
}

/// Drives both handoff paths over normal HTTP while the installed worker is running.
async fn verify_steering(
	app: &DemoApplication,
	routes: &Router,
	worker: &Worker,
	provider: &FixtureProvider,
	path: &str,
	other_path: &str,
	owner: &str,
	stranger: &str,
) -> TestResult {
	let data = &provider.fixture.steering;
	let image = upload_note_image(app, routes, owner, path, &data.image).await?;
	let late_image = upload_note_image(app, routes, owner, path, &data.late_image).await?;
	let other_image = upload_note_image(app, routes, owner, other_path, &data.image).await?;
	let accepted = enqueue(app, routes, &format!("{path}/queue"), owner, "steering-root", with_image(json!({"message":data.prompt}), &image)).await;
	assert_eq!(accepted.status, 202, "{}", body(&accepted));
	let head = body(&accepted);
	let id = head["conversationId"].as_str().ok_or("missing steered conversation id")?;
	let conversation = format!("{path}/{id}");
	let steering = format!("{conversation}/steer");
	let other = format!("{other_path}/{id}/steer");
	let interrupt = format!("{conversation}/interrupt");
	let other_interrupt = format!("{other_path}/{id}/interrupt");
	let inline = with_image(json!({"message":data.inline}), &image);
	let late = with_image(json!({"message":data.late}), &late_image);
	let confirmed = json!({"accepted":true,"requestId":head["requestId"]});
	let (processed, steered) = tokio::time::timeout(Duration::from_secs(12), async {
		tokio::join!(worker.run_once(), async {
			tokio::time::timeout(Duration::from_secs(4), provider.tool_gate.entered.notified()).await?;
			for (url, actor) in [(&steering, stranger), (&other, owner)] {
				let response = enqueue(app, routes, url, actor, "inline", inline.clone()).await;
				assert_eq!(response.status, 404, "{}", body(&response));
			}
			assert_eq!(enqueue(app, routes, &steering, owner, "", inline.clone()).await.status, 400);
			let other_file = enqueue(app, routes, &steering, owner, "other-file", json!({"message":data.inline,"files":[other_image]})).await;
			assert_eq!(other_file.status, 404);
			assert_eq!(enqueue(app, routes, &steering, owner, "null-files", json!({"message":data.inline,"files":null})).await.status, 400);
			for message in [&inline, &late] {
				let response = enqueue(app, routes, &steering, owner, "inline", message.clone()).await;
				assert_eq!(response.status, 200, "{}", body(&response));
				assert_eq!(body(&response), confirmed);
			}
			assert_eq!(stop_request(app, routes, &interrupt, stranger).await.status, 404);
			assert_eq!(stop_request(app, routes, &other_interrupt, owner).await.status, 404);
			provider.tool_gate.released.notify_one();
			tokio::time::timeout(Duration::from_secs(4), provider.answer_gate.entered.notified()).await?;
			// The next model call already consumed the message, so Send now has nothing to do.
			let read = stop_request(app, routes, &interrupt, owner).await;
			assert_eq!(read.status, 200);
			assert_eq!(body(&read)["interrupted"], false);
			for (key, message) in [("inline", &inline), ("late", &late), ("late", &late)] {
				let response = enqueue(app, routes, &steering, owner, key, message.clone()).await;
				assert_eq!(response.status, 200, "{}", body(&response));
				assert_eq!(body(&response), confirmed);
			}
			provider.answer_gate.released.notify_one();
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		})
	}).await?;
	steered?;
	assert!(matches!(processed?.ok_or("no steered delivery")?.status, ProcessStatus::Succeeded));
	check_usage(app, routes, &conversation, owner, head["requestId"].as_str().ok_or("missing steering request")?, &provider.fixture.usage.two).await;
	assert!(matches!(worker.run_once().await?.ok_or("no steering follow-up delivery")?.status, ProcessStatus::Succeeded));
	let idle = enqueue(app, routes, &steering, owner, "idle", inline).await;
	assert_eq!(idle.status, 200, "{}", body(&idle));
	assert_eq!(body(&idle), json!({"accepted":false,"requestId":null}));
	let history = routes.dispatch(request(Method::Get, &conversation, Some(owner), None), Arc::clone(&app.host)).await;
	assert_eq!(body(&history), json!({"conversationId":id,"context":measured_context(&provider.fixture.usage),"messages":[
		with_image(json!({"role":"user","text":data.prompt}), &image),
		with_image(json!({"role":"user","text":data.inline}), &image),
		{"role":"assistant","text":data.answer},
		with_image(json!({"role":"user","text":data.late}), &late_image),
		{"role":"assistant","text":data.followup_reply},
	]}));
	assert_eq!(provider.calls.load(Ordering::SeqCst), 12);
	Ok(())
}

/// Runs the same text path for the opt-in API-only build with no image processors.
fn with_image(mut message: Value, image: &str) -> Value {
	if cfg!(feature = "image-processing") {
		message["files"] = json!([image]);
	}
	message
}

/// Adopts fixture bytes through the private streaming router and its normal storage driver.
async fn upload_note_image(
	app: &DemoApplication,
	routes: &Router,
	owner: &str,
	conversation_path: &str,
	image: &NoteImage,
) -> db3_demo::DemoResult<String> {
	let (status, result) = post_fixture_attachment(
		app, routes, owner, conversation_path, (&image.name, &image.mime_type, image.bytes.clone()),
	).await?;
	assert_eq!(status, 201, "{result}");
	let id = result["attachment"]["id"].as_str().ok_or("missing attachment id")?;
	Ok(id.to_owned())
}

/// Streams a private test attachment through the real Notes route and returns its admission result.
pub(super) async fn post_fixture_attachment(
	app: &DemoApplication,
	routes: &Router,
	owner: &str,
	conversation_path: &str,
	(name, mime_type, bytes): (&str, &str, Vec<u8>),
) -> db3_demo::DemoResult<(u16, Value)> {
	let path = format!("{}/attachments", conversation_path.trim_end_matches("/conversation"));
	let mut metadata = request(Method::Post, &path, Some(owner), None);
	metadata.headers.insert("origin".into(), ORIGIN.into());
	metadata.headers.insert("content-type".into(), mime_type.into());
	metadata.headers.insert("x-filename".into(), name.into());
	let request = StreamingRequest {
		metadata,
		body: Box::pin(futures_util::stream::once(async move { Ok(bytes) })),
	};
	let mut response = routes
		.dispatch_stream(request, Arc::clone(&app.host))
		.await
		.map_err(|failure| format!("attachment route {}: {}", failure.status, failure.message))?;
	let mut bytes = Vec::new();
	while let Some(chunk) = response.body.next().await {
		bytes.extend(chunk?);
	}
	let result: Value = serde_json::from_slice(&bytes)?;
	Ok((response.status, result))
}

/// Sends an authenticated stop under the same-origin mutation policy.
async fn stop_request(
	app: &DemoApplication,
	routes: &Router,
	path: &str,
	cookie: &str,
) -> Response {
	let mut request = request(Method::Post, path, Some(cookie), None);
	request.headers.insert("origin".into(), ORIGIN.into());
	routes.dispatch(request, Arc::clone(&app.host)).await
}

/// Submits one durable question through the worker's normal authenticated API.
pub(super) async fn enqueue(
	app: &DemoApplication,
	routes: &Router,
	path: &str,
	cookie: &str,
	key: &str,
	data: Value,
) -> Response {
	let mut request = request(Method::Post, path, Some(cookie), Some(data));
	request.headers.insert("origin".into(), ORIGIN.into());
	request
		.headers
		.insert("content-type".into(), "application/json".into());
	request.headers.insert("idempotency-key".into(), key.into());
	routes.dispatch(request, Arc::clone(&app.host)).await
}

/// Creates an author-scoped note using the demo's installed app action.
pub(super) async fn create_note(app: &DemoApplication, routes: &Router, cookie: &str, data: Value) -> String {
	let response = routes
		.dispatch(
			request(Method::Post, "/demo/note/create", Some(cookie), Some(data)),
			Arc::clone(&app.host),
		)
		.await;
	assert_eq!(response.status, 201, "{}", body(&response));
	body(&response)["id"].as_str().unwrap().to_owned()
}

/// Sends a protected turn through the router as a same-origin browser request.
pub(super) async fn ask(
	app: &DemoApplication,
	routes: &Router,
	path: &str,
	cookie: &str,
	data: Value,
) -> Response {
	let mut request = request(Method::Post, path, Some(cookie), Some(data));
	request.headers.insert("origin".into(), ORIGIN.into());
	request
		.headers
		.insert("content-type".into(), "application/json".into());
	routes.dispatch(request, Arc::clone(&app.host)).await
}
