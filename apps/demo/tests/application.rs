//! Real service composition and shared Vue SSR behavior through framework-owned routes.
mod application_conversations;
mod application_compaction;
mod application_documents;
mod application_providers;
mod application_two_factor;
#[path = "../../../packages/app/src/testing/http_provider.rs"]
mod loopback;
#[cfg(unix)]
mod application_recovery;
#[path = "../../../packages/app/src/testing/mod.rs"]
mod support;
use db3_app::http::{Method, Request, Response};
use db3_app::queue::Cancellation;
use db3_demo::{DemoApplication, WorkflowWebhooks};
use futures_util::FutureExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use support::{TestDatabase, TestResult};

/// Builds an owned framework request without reaching a network or external provider.
fn request(method: Method, path: &str, cookie: Option<&str>, data: Option<Value>) -> Request {
	Request { remote_address: None,
		method,
		path: path.into(),
		query: None,
		headers: cookie
			.map(|cookie| BTreeMap::from([("cookie".into(), cookie.into())]))
			.unwrap_or_default(),
		body: data
			.map(|data| data.to_string().into_bytes())
			.unwrap_or_default(),
	}
}
/// Decodes a response while retaining a concise assertion boundary.
fn body(response: &Response) -> Value {
	serde_json::from_slice(&response.body)
		.unwrap_or_else(|_| json!({"raw":String::from_utf8_lossy(&response.body)}))
}
/// Waits for durable completion, including side effects after the note's SQL update.
async fn wait_for_job(application: &DemoApplication, id: &str) -> TestResult {
	let queue = application.services.queue()?;
	tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			let record = queue.inspect(id).await?.ok_or("job disappeared")?;
			match record.status {
				db3_app::queue::JobStatus::Succeeded => {
					return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
				}
				db3_app::queue::JobStatus::Failed => return Err("demo job failed".into()),
				_ => tokio::time::sleep(std::time::Duration::from_millis(30)).await,
			}
		}
	})
	.await??;
	Ok(())
}

/// Ensures aggregate data and work counts remain scoped to the authenticated account.
async fn verify_account_boundary(
	application: &DemoApplication,
	routes: &db3_app::http::Router,
	cookie: &str,
	note_id: &str,
	verify_workflow: bool,
) -> TestResult {
	let second = application
		.services
		.auth
		.register_with_password(
			"Second account",
			"second@example.test",
			"second-workspace-password",
			db3_app::auth::TokenOptions::default(),
		)
		.await?;
	let other_cookie = format!("db3_demo_session={}", second.token);
	verify_note_count(application, routes, Some(&other_cookie), 200, 0).await;
	let owner = application
		.services
		.auth
		.find_by_email("demo@example.test")
		.await?
		.unwrap();
	let mut delayed = db3_app::queue::DispatchRequest::new(
		db3_app::apps::AppPath::new("demo")?,
		"demo.summarize",
		1,
		json!({"id":note_id,"user":owner.id}),
	);
	delayed.delay = std::time::Duration::from_secs(60);
	application.services.queue()?.dispatch(delayed).await?;
	let own = routes
		.dispatch(
			request(Method::Get, "/demo/workspace/show", Some(cookie), None),
			Arc::clone(&application.host),
		)
		.await;
	assert_eq!(own.status, 200);
	assert_eq!(body(&own)["jobs_pending"], 1);
	let other = routes
		.dispatch(
			request(
				Method::Get,
				"/demo/workspace/show",
				Some(&other_cookie),
				None,
			),
			Arc::clone(&application.host),
		)
		.await;
	assert_eq!(other.status, 200);
	let data = body(&other);
	assert_eq!(data["jobs_pending"], 0);
	for key in ["notes", "files", "inbox"] {
		assert!(
			data[key].as_array().unwrap().is_empty(),
			"{key} must remain account-owned"
		);
	}
	let denied = routes
		.dispatch(
			request(
				Method::Post,
				"/demo/note/summarize",
				Some(&other_cookie),
				Some(json!({"id":note_id})),
			),
			Arc::clone(&application.host),
		)
		.await;
	assert_eq!(denied.status, 404);
	if verify_workflow {
		verify_workflow_preview(application, routes, cookie, &other_cookie, note_id).await;
	}
	Ok(())
}

/// Reads a private cached count using the same protocol as the other editions.
async fn verify_note_count(
	application: &DemoApplication,
	routes: &db3_app::http::Router,
	cookie: Option<&str>,
	status: u16,
	count: i64,
) {
	let response = routes.dispatch(
		request(Method::Get, "/api/notes/stats", cookie, None),
		Arc::clone(&application.host),
	).await;
	assert_eq!(response.status, status, "{}", body(&response));
	if status == 200 {
		assert_eq!(body(&response), json!({"count":count}));
	}
}

/// Verifies the normal Notes trigger routes and the installed worker's output.
async fn verify_notes_triggers(application: &DemoApplication, routes: &db3_app::http::Router) -> TestResult {
	let mut incoming = request(
		Method::Post,
		"/_db3/flows/note-intake/web",
		None,
		Some(json!({"body":"  inbound memo  "})),
	);
	incoming.headers.insert("content-type".into(), "application/json".into());
	incoming.headers.insert("idempotency-key".into(), "notes-test-delivery".into());
	let mut denied_request = incoming.clone();
	denied_request.headers.insert("authorization".into(), "Bearer wrong".into());
	let denied = routes.dispatch(denied_request, Arc::clone(&application.host)).await;
	assert_eq!(denied.status, 401);
	incoming.headers.insert("authorization".into(), "Bearer notes-test-hook".into());
	let accepted = routes.dispatch(incoming, Arc::clone(&application.host)).await;
	assert_eq!(accepted.status, 202, "{}", body(&accepted));
	let acceptance = body(&accepted);
	let id = acceptance["runId"].as_str().ok_or("webhook run ID missing")?;
	let form = "/_db3/flows/note-intake/intake/form";
	let page = routes.dispatch(request(Method::Get, form, None, None), Arc::clone(&application.host)).await;
	assert_eq!(page.status, 200);
	assert!(!page.headers.contains_key("x-frame-options"));
	assert!(page.headers["content-security-policy"].contains("frame-ancestors *"));
	assert!(String::from_utf8_lossy(&page.body).contains("<h1>Add note</h1>"));
	let mut submission = request(Method::Post, form, None, None);
	submission.headers.insert("content-type".into(), "application/x-www-form-urlencoded".into());
	submission.headers.insert("origin".into(), "https://notes-embed.example.test".into());
	submission.body = b"body=Form+note".to_vec();
	let submitted = routes.dispatch(submission, Arc::clone(&application.host)).await;
	assert_eq!(submitted.status, 200);
	assert!(String::from_utf8_lossy(&submitted.body).contains("Thank you. We have your message."));
	tokio::time::timeout(std::time::Duration::from_secs(5), async {
		loop {
			let (status, saved): (String, Option<String>) = sqlx::query_as(
				"SELECT status,CAST(JSON_UNQUOTE(JSON_EXTRACT(output,'$.saved')) AS CHAR CHARACTER SET utf8mb4)
				FROM db3_flow_graph_runs WHERE id=?"
			).bind(id).fetch_one(application.services.database.pool()).await?;
			let (form_status, form_saved): (String, Option<String>) = sqlx::query_as(
				"SELECT status,CAST(JSON_UNQUOTE(JSON_EXTRACT(output,'$.saved')) AS CHAR CHARACTER SET utf8mb4)
				FROM db3_flow_graph_runs WHERE JSON_UNQUOTE(JSON_EXTRACT(input,'$.body'))=?"
			).bind("Form note").fetch_one(application.services.database.pool()).await?;
			match (status.as_str(), form_status.as_str()) {
				("completed", "completed") => {
					assert_eq!(saved.as_deref(), Some("stored inbound memo"));
					assert_eq!(form_saved.as_deref(), Some("stored Form note"));
					let occurrences: i64 = sqlx::query_scalar(
						"SELECT COUNT(*) FROM db3_flow_graph_schedules receipt
						JOIN db3_queue_jobs job ON job.id=receipt.job_id
						WHERE JSON_UNQUOTE(JSON_EXTRACT(job.payload,'$.schedule'))=?",
					).bind("flows.note-intake.daily").fetch_one(application.services.database.pool()).await?;
					assert!(occurrences > 0, "the Notes worker did not seed its daily workflow");
					return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(());
				}
				("failed", _) | (_, "failed") => return Err("Notes trigger workflow failed".into()),
				_ => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
			}
		}
	}).await?
}

/// Checks the portable workflow entry point against actual owner-scoped records.
async fn verify_workflow_preview(
	application: &DemoApplication,
	routes: &db3_app::http::Router,
	cookie: &str,
	other_cookie: &str,
	note_id: &str,
) {
	let path = format!("/api/notes/{note_id}/workflow-preview");
	for (cookie, data, expected) in [
		(None, json!({"visibility":"summary"}), 401),
		(Some(other_cookie), json!({"visibility":"summary"}), 404),
		(Some(cookie), json!({"body":"client replacement"}), 400),
		(Some(cookie), json!({}), 200),
		(Some(cookie), json!({"visibility":"summary"}), 200),
	] {
		let mut preview = request(Method::Post, &path, cookie, Some(data.clone()));
		preview.headers.insert("origin".into(), "http://127.0.0.1:3002".into());
		let response = routes.dispatch(preview, Arc::clone(&application.host)).await;
		assert_eq!(response.status, expected, "{}", body(&response));
		if expected == 200 {
			let output = &body(&response)["output"];
			assert_eq!(output["normalised"], "Concrete fields, async jobs, and AI tool execution share one application.");
			assert_eq!(output["summary"].is_string(), data["visibility"] == "summary");
		}
	}
}
/// Cancels or aborts only this test's worker if an assertion unwinds before normal teardown.
struct WorkerGuard {
	stop: Cancellation,
	task: Option<tokio::task::JoinHandle<()>>,
}
impl Drop for WorkerGuard {
	/// Releases owned test work without touching any other process or worker.
	fn drop(&mut self) {
		self.stop.cancel();
		if let Some(task) = &self.task {
			task.abort();
		}
	}
}
/// Verifies sign-in, field CRUD, AI tool loop, durable worker, media and flow composition.
#[tokio::test]
async fn comparable_application_exercises_real_framework_services() -> TestResult {
	let fixture = TestDatabase::new("demo_app").await?;
	let directory = std::env::temp_dir().join(format!("db3-demo-test-{}", ulid::Ulid::new()));
	let mut application = None;
	let mut worker = WorkerGuard {
		stop: Cancellation::new(),
		task: None,
	};
	let result = std::panic::AssertUnwindSafe(async {
		let workflow = if let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") {
			Some(tokio::fs::read(std::path::PathBuf::from(root).join("fixtures/note-intake.flow.json")).await?)
		} else {
			None
		};
		let running = Arc::new(if let Some(source) = workflow.as_deref() {
			let settings = BTreeMap::from([("NOTE_INTAKE_TOKEN".into(), "notes-test-hook".into())]);
			DemoApplication::create_with_webhooks(
				fixture.database_url(),
				&directory,
				WorkflowWebhooks::new(source, settings)?,
			).await?
		} else {
			DemoApplication::create(fixture.database_url(), &directory).await?
		});
		application = Some(Arc::clone(&running));
		let application = running;
		let routes = application.router_with_workflow("http://127.0.0.1:3002", workflow.as_deref())?;
		let worker_app = Arc::clone(&application);
		let worker_stop = worker.stop.clone();
		worker.task = Some(tokio::spawn(async move {
			worker_app.work(worker_stop).await.unwrap();
		}));
		if workflow.is_some() {
			verify_notes_triggers(&application, &routes).await?;
		}

		let page = routes.dispatch(
			request(Method::Get, "/", None, None), Arc::clone(&application.host)
		).await;
		let client = routes.dispatch(
			request(Method::Get, "/assets/client.js", None, None), Arc::clone(&application.host)
		).await;
		if cfg!(feature = "vue-ssr") {
			assert_eq!(page.status, 200, "{}", String::from_utf8_lossy(&page.body));
			let html = String::from_utf8(page.body)?;
			assert!(html.contains("db3-state"));
			assert!(html.contains("/assets/client.js"));
			assert!(html.contains("<main"), "the first response must contain rendered Vue content");
			assert_eq!(client.status, 200);
		} else {
			assert_eq!(page.status, 404);
			assert_eq!(client.status, 404);
		}
		let assistant = routes.dispatch(
			request(Method::Get, "/notes/assistant.html", None, None), Arc::clone(&application.host)
		).await;
		assert_eq!(assistant.status, 200);
		assert!(String::from_utf8(assistant.body)?.contains("/notes/assistant.mjs"));
		let assistant_module = routes.dispatch(
			request(Method::Get, "/notes/assistant.mjs", None, None), Arc::clone(&application.host)
		).await;
		assert_eq!(assistant_module.status, 200);
		assert_eq!(assistant_module.headers.get("content-type").map(String::as_str), Some("text/javascript; charset=utf-8"));
		let denied = routes.dispatch(
			request(Method::Post, "/demo/note/create", None, Some(json!({"title":"private","body":"private"}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(denied.status, 401);
		let signed = routes.dispatch(
			request(Method::Post, "/demo/session/create", None, Some(json!({"email":"demo@example.test","password":"demo-workspace-password"}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(signed.status, 200, "{}", body(&signed));
		let cookie = signed.headers["set-cookie"].split(';').next().unwrap().to_owned();
		assert!(!body(&signed).to_string().contains("token"));
		verify_note_count(&application, &routes, None, 401, 0).await;
		verify_note_count(&application, &routes, Some(&cookie), 200, 0).await;
		for fields in [
			json!({"title":" \t\u{2003}", "body":"Valid body"}),
			json!({"title":"Valid title", "body":"\n\u{a0} "}),
		] {
			let invalid = routes.dispatch(
				request(Method::Post, "/demo/note/create", Some(&cookie), Some(fields)),
				Arc::clone(&application.host)
			).await;
			assert_eq!(invalid.status, 422, "{}", body(&invalid));
		}
		verify_note_count(&application, &routes, Some(&cookie), 200, 0).await;
		let created = routes.dispatch(
			request(Method::Post, "/demo/note/create", Some(&cookie), Some(json!({"title":"Framework demo","body":"Concrete fields, async jobs, and AI tool execution share one application."}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(created.status, 201, "{}", body(&created));
		assert_eq!(created.headers["cache-control"], "private, no-store");
		let id = body(&created)["id"].as_str().unwrap().to_owned();
		verify_note_count(&application, &routes, Some(&cookie), 200, 1).await;
		assert!(!body(&created).as_object().unwrap().contains_key("owner"));
		let ask = routes.dispatch(
			request(Method::Post, "/demo/ai/ask", Some(&cookie), Some(json!({"prompt":"What is in my workspace?"}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(ask.status, 200, "{}", body(&ask));
		assert_eq!(body(&ask)["tool_calls"], 1);
		assert!(body(&ask)["text"].as_str().unwrap().contains("Framework demo"));
		let queued = routes.dispatch(
			request(Method::Post, "/demo/note/summarize", Some(&cookie), Some(json!({"id":id}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(queued.status, 202, "{}", body(&queued));
		wait_for_job(&application, body(&queued)["job_id"].as_str().unwrap()).await?;
		let upload = routes.dispatch(
			request(Method::Post, "/demo/media/create", Some(&cookie), Some(json!({"name":"example.txt","mime_type":"text/plain","bytes":[104,101,108,108,111]}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(upload.status, 201, "{}", body(&upload));
		let flow = routes.dispatch(
			request(Method::Post, "/demo/flow/run", Some(&cookie), Some(json!({"text":"  durable    workflow  "}))),
			Arc::clone(&application.host)
		).await;
		assert_eq!(flow.status, 200, "{}", body(&flow));
		assert_eq!(body(&flow)["status"], "succeeded");
		assert_eq!(body(&flow)["output"]["text"], "durable workflow");
		let export = routes.dispatch(
			request(Method::Get, "/demo/serialization/export", Some(&cookie), None),
			Arc::clone(&application.host)
		).await;
		assert_eq!(export.status, 200, "{}", body(&export));
		assert_eq!(body(&export)["restored"][0]["id"], id);
		let snapshot = routes.dispatch(
			request(Method::Get, "/demo/workspace/show", Some(&cookie), None),
			Arc::clone(&application.host)
		).await;
		assert_eq!(snapshot.status, 200, "{}", body(&snapshot));
		assert_eq!(body(&snapshot)["files"].as_array().unwrap().len(), 1);
		assert!(!body(&snapshot)["inbox"].as_array().unwrap().is_empty());
		assert_eq!(body(&snapshot)["ai_mode"], "Demo provider");
		let mut previews = tokio::fs::read_dir(directory.join("mail")).await?;
		let mut count = 0;
		while previews.next_entry().await?.is_some() { count += 1; }
		assert!(count >= 2, "note and summary notifications create actual mail previews");
		verify_account_boundary(&application, &routes, &cookie, &id, workflow.is_some()).await?;
		assert!(Arc::ptr_eq(&application.host.ai()?, &application.services.ai));
		assert!(Arc::ptr_eq(&application.host.media()?, &application.services.media));
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	}).catch_unwind().await;
	worker.stop.cancel();
	let worker_result = if let Some(task) = worker.task.take() {
		task.await
	} else {
		Ok(())
	};
	let close = if let Some(application) = application.take() {
		application.close().await
	} else {
		Ok(())
	};
	let cleanup = fixture.cleanup().await;
	let files = tokio::fs::remove_dir_all(directory).await;
	cleanup?;
	close?;
	worker_result?;
	if let Err(error) = files {
		if error.kind() != std::io::ErrorKind::NotFound {
			return Err(error.into());
		}
	}
	match result {
		Ok(result) => result,
		Err(panic) => std::panic::resume_unwind(panic),
	}
}
