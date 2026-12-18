//! Provider-private Notes continuation through actual Responses and the durable application worker.

use db3_app::ai::{ApiStyle, HttpProvider};
use db3_app::http::Method;
use db3_app::queue::{ProcessStatus, Worker, WorkerOptions};
use db3_demo::{DemoApplication, DemoResult};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

use super::application_conversations::{ask, create_note, enqueue, ORIGIN};
use super::{body, request, support::TestDatabase};

use super::loopback::{Server, StagedReply};

#[derive(Deserialize)]
struct Turn {
	message: String,
	reply: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	model: String,
	threshold: NonZeroU32,
	window_tokens: NonZeroU32,
	note: Value,
	first: Turn,
	later: Turn,
	rotated: Turn,
	checkpoint: Value,
	reasoning: Value,
	tool: Value,
	usage: Value,
	context: Value,
}

struct SimulatedProvider {
	fixture: Fixture,
	calls: AtomicUsize,
	entered: Notify,
	release: Arc<Notify>,
	compacted: Notify,
	resume: Notify,
}

impl SimulatedProvider {
	/// Confirms the opaque prefix and normal tool pair on the wire across request and host boundaries.
	async fn respond(&self, request: &str) -> StagedReply {
		let (headers, raw) = request.split_once("\r\n\r\n").unwrap();
		assert!(headers.starts_with("POST /v1/responses "));
		let fixture = &self.fixture;
		let input: Value = serde_json::from_str(raw).unwrap();
		assert_eq!(input["model"], fixture.model);
		assert_eq!(input["store"], false);
		assert_eq!(input["stream"], true);
		assert_eq!(input["include"], json!(["reasoning.encrypted_content"]));
		assert_eq!(
			input["context_management"],
			json!([{"type":"compaction","compact_threshold":fixture.threshold}])
		);
		let wire = input["input"].to_string();
		let secret = fixture.checkpoint["encrypted_content"].as_str().unwrap();
		let index = self.calls.fetch_add(1, Ordering::SeqCst);
		let reply = match index {
			0 => {
				assert!(wire.contains(&fixture.first.message));
				assert!(!wire.contains(secret) && !wire.contains(&fixture.later.message));
				self.entered.notify_one();
				let output = vec![fixture.checkpoint.clone(), fixture.reasoning.clone(), fixture.tool.clone()];
				let first = frame(json!({"type":"response.output_item.added","item":fixture.checkpoint}));
				let terminal = frame(json!({"type":"response.completed","response":self.response(output, fixture.usage.clone())}));
				return StagedReply { status: 200, kind: "text/event-stream".into(), first,
					remaining: Some((Arc::clone(&self.release), terminal)) };
			}
			1 | 2 => {
				assert_eq!(input["input"][0], fixture.checkpoint);
				assert_eq!(input["input"][1], fixture.reasoning);
				assert_eq!(input["input"][2], fixture.tool);
				assert!(!wire.contains(&fixture.first.message));
				assert_eq!(wire.matches(secret).count(), 1);
				assert_eq!(wire.matches("function_call_output").count(), 1);
				assert!(wire.contains(fixture.note["body"].as_str().unwrap()));
				if index == 1 {
					assert!(!wire.contains(&fixture.later.message));
					self.compacted.notify_one();
					self.resume.notified().await;
					(&fixture.first.reply, json!({"input_tokens":fixture.context["first"]["inputTokens"]}))
				} else {
					assert_eq!(wire.matches(&fixture.later.message).count(), 1);
					assert!(wire.contains(&fixture.first.reply));
					(&fixture.later.reply, json!({"input_tokens":fixture.context["later"]["inputTokens"]}))
				}
			}
			3 => {
				assert!(headers
					.to_ascii_lowercase()
					.contains("authorization: bearer context-fixture-rotated"));
				assert!(!wire.contains(secret));
				assert!(!wire.contains(fixture.reasoning["encrypted_content"].as_str().unwrap()));
				assert!(
					wire.contains(&fixture.first.message) && wire.contains(&fixture.later.reply)
				);
				(&fixture.rotated.reply, Value::Null)
			}
			_ => panic!("unexpected provider request"),
		};
		let (text, usage) = reply;
		let body = self.response(vec![
			json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}),
		], usage);
		(200, "application/json".into(), body.to_string()).into()
	}

	/// Builds a confirmed Responses body with the shared reported usage.
	fn response(&self, output: Vec<Value>, usage: Value) -> Value {
		json!({"status":"completed","model":self.fixture.model,"output":output,"usage":usage})
	}
}

/// Encodes an actual Responses stream frame for the loopback server.
fn frame(event: Value) -> String { format!("data: {event}\n\n") }

/// Reads the public context field through normal owner-scoped HTTP authorization.
async fn read_context(app: &DemoApplication, routes: &db3_app::http::Router, path: &str, owner: &str) -> Value {
	let history = routes.dispatch(request(Method::Get, path, Some(owner), None), Arc::clone(&app.host)).await;
	assert_eq!(history.status, 200, "{}", body(&history));
	body(&history)["context"].clone()
}

/// Starts the actual Notes app with its isolated provider account and configured context threshold.
async fn open(
	database: &TestDatabase,
	directory: &Path,
	server: &Server,
	fixture: &Fixture,
	key: &str,
) -> DemoResult<DemoApplication> {
	let mut provider = HttpProvider::new(
		"notes-context-fixture",
		&fixture.model,
		&server.url,
		key,
		ApiStyle::Responses,
	)?
	.with_compaction_threshold(fixture.threshold);
	if key != "context-fixture-rotated" {
		provider = provider.with_context_window(&fixture.model, fixture.window_tokens);
	}
	DemoApplication::create_with_provider(database.database_url(), directory, Arc::new(provider))
		.await
}

/// Consumes one real application-owned job without racing a following delivery.
async fn run_one(app: &DemoApplication) -> DemoResult {
	let worker = Worker::new(
		app.services.queue()?,
		Arc::clone(&app.host),
		app.runtime.active_apps().job_handlers()?,
		WorkerOptions::default(),
	)?;
	let result = worker
		.run_once()
		.await?
		.ok_or("no Notes compaction delivery")?;
	assert!(
		matches!(result.status, ProcessStatus::Succeeded),
		"{:?}",
		result.status
	);
	Ok(())
}

/// Verifies the model sees only compacted history, while its owner retains every saved turn.
#[tokio::test]
async fn shared_notes_compaction_survives_worker_replacement_and_key_rotation() -> DemoResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let fixture: Fixture = serde_json::from_slice(
		&tokio::fs::read(std::path::PathBuf::from(root).join("fixtures/notes-compaction-v1.json"))
			.await?,
	)?;
	let simulated = Arc::new(SimulatedProvider {
		fixture,
		calls: AtomicUsize::new(0),
		entered: Notify::new(),
		release: Arc::new(Notify::new()),
		compacted: Notify::new(),
		resume: Notify::new(),
	});
	let server = Server::start_staged({
		let simulated = Arc::clone(&simulated);
		move |request| {
			let simulated = Arc::clone(&simulated);
			async move { simulated.respond(&request).await }
		}
	})
	.await;
	let database = TestDatabase::new("notes_compaction").await?;
	let directory = std::env::temp_dir().join(format!("db3-demo-compaction-{}", ulid::Ulid::new()));
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		let fixture = &simulated.fixture;
		application = Some(
			open(
				&database,
				&directory,
				&server,
				fixture,
				"context-fixture-original",
			)
			.await?,
		);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let session = app
			.services
			.auth
			.register_with_password(
				"Context owner",
				"compaction-owner@example.test",
				"fixture-password-123",
				Default::default(),
			)
			.await?;
		let owner = format!("db3_demo_session={}", session.token);
		let stranger = app
			.services
			.auth
			.register_with_password(
				"Other user",
				"compaction-stranger@example.test",
				"fixture-password-123",
				Default::default(),
			)
			.await?;
		let stranger = format!("db3_demo_session={}", stranger.token);
		let note = create_note(app, &routes, &owner, fixture.note.clone()).await;
		let path = format!("/api/notes/{note}/conversation");
		let queue_path = format!("{path}/queue");
		let first = enqueue(
			app,
			&routes,
			&queue_path,
			&owner,
			"compact-first",
			json!({"message":fixture.first.message}),
		)
		.await;
		assert_eq!(first.status, 202, "{}", body(&first));
		let first = body(&first);
		let id = first["conversationId"]
			.as_str()
			.ok_or("missing conversation ID")?;
		let history_path = format!("{path}/{id}");
		assert_eq!(read_context(app, &routes, &history_path, &owner).await, Value::Null);
		let (_, later) = tokio::try_join!(run_one(app), async {
			tokio::time::timeout(Duration::from_secs(8), simulated.entered.notified()).await?;
			// The simulated provider has sent its first frame and is blocked on the terminal one.
			tokio::time::timeout(Duration::from_secs(5), async {
				while read_context(app, &routes, &history_path, &owner).await != fixture.context["compacting"] {
					tokio::time::sleep(Duration::from_millis(20)).await;
				}
			}).await?;
			let later = enqueue(
				app,
				&routes,
				&queue_path,
				&owner,
				"compact-pending",
				json!({"message":fixture.later.message,"conversationId":id}),
			)
			.await;
			simulated.release.notify_one();
			tokio::time::timeout(Duration::from_secs(8), simulated.compacted.notified()).await?;
			assert_eq!(read_context(app, &routes, &history_path, &owner).await, fixture.context["compacted"]);
			simulated.resume.notify_one();
			assert_eq!(later.status, 202, "{}", body(&later));
			Ok::<_, Box<dyn std::error::Error + Send + Sync>>(body(&later))
		})?;
		assert_eq!(read_context(app, &routes, &history_path, &owner).await, fixture.context["first"]);
		drop(routes);
		application.take().unwrap().close().await?;
		application = Some(
			open(
				&database,
				&directory,
				&server,
				fixture,
				"context-fixture-original",
			)
			.await?,
		);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		assert_eq!(read_context(app, &routes, &history_path, &owner).await, fixture.context["first"]);
		run_one(app).await?;
		let completed = format!(
			"{history_path}/runs/{}",
			later["requestId"]
				.as_str()
				.ok_or("missing queued request ID")?
		);
		let status = routes
			.dispatch(
				request(Method::Get, &completed, Some(&owner), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(body(&status)["text"], fixture.later.reply);
		let history = routes
			.dispatch(
				request(Method::Get, &history_path, Some(&owner), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(history.status, 200);
		assert_eq!(body(&history)["context"], fixture.context["later"]);
		let transcript = body(&history).to_string();
		for text in [
			&fixture.first.message,
			&fixture.first.reply,
			&fixture.later.message,
			&fixture.later.reply,
		] {
			assert_eq!(transcript.matches(text).count(), 1, "{transcript}");
		}
		assert!(!transcript.contains(fixture.checkpoint["encrypted_content"].as_str().unwrap()));
		assert!(!transcript.contains(fixture.reasoning["encrypted_content"].as_str().unwrap()));
		let hidden = routes
			.dispatch(
				request(Method::Get, &history_path, Some(&stranger), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(hidden.status, 404);
		drop(routes);
		application.take().unwrap().close().await?;
		application = Some(
			open(
				&database,
				&directory,
				&server,
				fixture,
				"context-fixture-rotated",
			)
			.await?,
		);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let reply = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"message":fixture.rotated.message,"conversationId":id}),
		)
		.await;
		assert_eq!(reply.status, 200, "{}", body(&reply));
		assert_eq!(body(&reply)["text"], fixture.rotated.reply);
		assert_eq!(read_context(app, &routes, &history_path, &owner).await, fixture.context["rotated"]);
		assert_eq!(simulated.calls.load(Ordering::SeqCst), 4);
		Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
	simulated.release.notify_one();
	simulated.resume.notify_one();
	drop(server);
	let close = match application.take() {
		Some(app) => app.close().await,
		None => Ok(()),
	};
	let cleanup = database.cleanup().await;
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
