//! Notes document delivery through real media, durable worker and Responses transport.

use db3_app::ai::{ApiStyle, HttpProvider};
use db3_app::http::Method;
use db3_app::queue::{ProcessStatus, Worker, WorkerOptions};
use db3_demo::{DemoApplication, DemoResult};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use super::application_conversations::{
	ask, create_note, enqueue, post_fixture_attachment, ORIGIN,
};
use super::{body, request, support::TestDatabase};

use super::loopback::Server;

#[derive(Deserialize)]
struct Turn {
	message: String,
	reply: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct File {
	name: String,
	mime_type: String,
	contents: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Image {
	name: String,
	mime_type: String,
	bytes: Vec<u8>,
}

#[derive(Deserialize)]
struct RowRead {
	input: Value,
	want: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	note: Value,
	file: File,
	image: Image,
	first: Turn,
	queued: Turn,
	row_read: RowRead,
	rotated: Turn,
	removed: Turn,
}

struct SimulatedProvider {
	fixture: Fixture,
	uploads: [AtomicUsize; 2],
	models: AtomicUsize,
	rows_files: OnceLock<(String, String)>,
}

impl SimulatedProvider {
	/// Confirms the exact uploaded bytes and that only the current account's receipt reaches the model.
	fn respond(&self, request: &str) -> (u16, String, String) {
		let (headers, body) = request.split_once("\r\n\r\n").unwrap();
		let headers = headers.to_ascii_lowercase();
		let (account, key) = if headers.contains("authorization: bearer fixture-first") {
			(0, "fixture-first")
		} else {
			assert!(headers.contains("authorization: bearer fixture-rotated"));
			(1, "fixture-rotated")
		};
		let receipt = format!("file-{key}");
		let response = if headers.starts_with("post /v1/files ") {
			assert!(headers.contains("content-type: multipart/form-data;"));
			assert!(body.contains("name=\"purpose\"\r\n\r\nuser_data"));
			let file = &self.fixture.file;
			assert!(body.contains(&format!(
				"filename=\"{}\"\r\nContent-Type: {}\r\n\r\n{}",
				file.name, file.mime_type, file.contents
			)));
			self.uploads[account].fetch_add(1, Ordering::SeqCst);
			json!({"id":receipt})
		} else {
			assert!(headers.starts_with("post /v1/responses "));
			let index = self.models.fetch_add(1, Ordering::SeqCst);
			let turn = [
				&self.fixture.first,
				&self.fixture.queued,
				&self.fixture.queued,
				&self.fixture.rotated,
				&self.fixture.removed,
			][index];
			assert_eq!(account, usize::from(index >= 3));
			let payload: Value = serde_json::from_str(body).unwrap();
			let user = payload["input"]
				.as_array()
				.unwrap()
				.iter()
				.rev()
				.find(|item| item["role"] == "user")
				.unwrap();
			assert!(user.to_string().contains(&turn.message));
			assert!(!body.contains("file_data"));
			if index == 4 {
				assert!(body.contains("can no longer be shown"));
				assert!(!body.contains("file-fixture-"));
			} else {
				assert!(
					body.contains(&format!("\"file_id\":\"{receipt}\"")),
					"receipt missing after {} uploads: {body}",
					self.uploads[account].load(Ordering::SeqCst)
				);
				assert_eq!(body.matches("file-fixture-").count(), 1);
				if cfg!(feature = "image-processing") {
					assert!(body.find("input_file").unwrap() < body.find("input_image").unwrap());
				}
			}
			if index == 1 {
				assert!(payload["tools"]
					.as_array()
					.unwrap()
					.iter()
					.any(|tool| tool["name"] == "read_attached_rows"));
				assert!(body.contains("Call read_attached_rows"));
				self.row_calls()
			} else {
				if index == 2 {
					self.verify_rows(&payload);
				}
				json!({"status":"completed","model":"test-model","output_text":turn.reply})
			}
		};
		(200, "application/json".into(), response.to_string())
	}

	/// Requests the saved document and a separate managed file that was never attached to the conversation.
	fn row_calls(&self) -> Value {
		let (attached, unattached) = self.rows_files.get().unwrap();
		let output: Vec<_> = [("attached-rows", attached), ("unattached-rows", unattached)].into_iter().map(|(call, file)| {
			let mut arguments = self.fixture.row_read.input.clone();
			arguments["file"] = json!(file);
			json!({"type":"function_call","call_id":call,"name":"read_attached_rows","arguments":arguments.to_string()})
		}).collect();
		json!({"status":"completed","model":"test-model","output":output})
	}

	/// Verifies the exact attached page and explicit denial of the unattached file.
	fn verify_rows(&self, payload: &Value) {
		let results: serde_json::Map<String, Value> = payload["input"]
			.as_array()
			.unwrap()
			.iter()
			.filter(|item| item["type"] == "function_call_output")
			.map(|item| {
				let output = serde_json::from_str(item["output"].as_str().unwrap()).unwrap();
				(item["call_id"].as_str().unwrap().to_owned(), output)
			})
			.collect();
		assert_eq!(
			Value::Object(results),
			json!({
				"attached-rows":self.fixture.row_read.want,
				"unattached-rows":{"error":"No file with that id is attached to this conversation."}
			})
		);
	}
}

/// Opens a new application instance with a fresh provider and the same owner data.
async fn open(
	database: &TestDatabase,
	directory: &Path,
	server: &Server,
	key: &str,
) -> DemoResult<DemoApplication> {
	let provider = HttpProvider::new(
		"synthetic",
		"test-model",
		&server.url,
		key,
		ApiStyle::Responses,
	)?;
	DemoApplication::create_with_provider(database.database_url(), directory, Arc::new(provider))
		.await
}

/// Verifies scoped document processing, account-local receipts and cache reuse across a real worker restart.
#[tokio::test]
async fn shared_notes_documents_survive_restart_and_account_rotation() -> DemoResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let source =
		tokio::fs::read(std::path::PathBuf::from(root).join("fixtures/notes-documents-v1.json"))
			.await?;
	let provider = Arc::new(SimulatedProvider {
		fixture: serde_json::from_slice(&source)?,
		uploads: Default::default(),
		models: Default::default(),
		rows_files: OnceLock::new(),
	});
	let server = Server::start({
		let provider = Arc::clone(&provider);
		move |request| provider.respond(request)
	})
	.await;
	let database = TestDatabase::new("notes_documents").await?;
	let directory = std::env::temp_dir().join(format!("db3-demo-documents-{}", ulid::Ulid::new()));
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		let fixture = &provider.fixture;
		application = Some(open(&database, &directory, &server, "fixture-first").await?);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let session = app
			.services
			.auth
			.register_with_password(
				"Document owner",
				"documents-owner@example.test",
				"fixture-password-123",
				Default::default(),
			)
			.await?;
		let owner = format!("db3_demo_session={}", session.token);
		let note_id = create_note(app, &routes, &owner, fixture.note.clone()).await;
		let other_id = create_note(
			app,
			&routes,
			&owner,
			json!({"title":"Another note","body":"Separate source."}),
		)
		.await;
		let path = format!("/api/notes/{note_id}/conversation");
		let other_path = format!("/api/notes/{other_id}/conversation");
		let file = &fixture.file;
		let mut files = Vec::new();
		for destination in [&path, &other_path, &path] {
			let (status, value) = post_fixture_attachment(
				app,
				&routes,
				&owner,
				destination,
				(
					&file.name,
					&file.mime_type,
					file.contents.as_bytes().to_vec(),
				),
			)
			.await?;
			assert_eq!(status, 201, "{value}");
			let id = value["attachment"]["id"]
				.as_str()
				.ok_or("missing managed file id")?;
			files.push(id.to_owned());
		}
		provider
			.rows_files
			.set((files[0].clone(), files[2].clone()))
			.unwrap();
		let (invalid, _) = post_fixture_attachment(
			app,
			&routes,
			&owner,
			&path,
			(
				&file.name,
				"application/pdf",
				file.contents.as_bytes().to_vec(),
			),
		)
		.await?;
		assert_eq!(invalid, 400);
		let mut input_files = vec![files[0].clone()];
		if cfg!(feature = "image-processing") {
			let image = &fixture.image;
			let (status, ready) = post_fixture_attachment(
				app,
				&routes,
				&owner,
				&path,
				(&image.name, &image.mime_type, image.bytes.clone()),
			)
			.await?;
			assert_eq!(status, 201, "{ready}");
			input_files.push(
				ready["attachment"]["id"]
					.as_str()
					.ok_or("missing raster ID")?
					.to_owned(),
			);
		}
		let foreign = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"message":fixture.first.message,"files":[files[1]]}),
		)
		.await;
		assert_eq!(foreign.status, 404);
		assert_eq!(provider.models.load(Ordering::SeqCst), 0);
		assert_eq!(provider.uploads[0].load(Ordering::SeqCst), 0);
		let answer = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"message":fixture.first.message,"files":input_files}),
		)
		.await;
		assert_eq!(answer.status, 200, "{}", body(&answer));
		let answer = body(&answer);
		assert_eq!(answer["text"], fixture.first.reply);
		let conversation_id = answer["conversationId"]
			.as_str()
			.ok_or("missing conversation ID")?;
		let conversation = format!("{path}/{conversation_id}");
		drop(routes);
		application.take().unwrap().close().await?;
		application = Some(open(&database, &directory, &server, "fixture-first").await?);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let queued = enqueue(
			app,
			&routes,
			&format!("{path}/queue"),
			&owner,
			"doc-restart",
			json!({"message":fixture.queued.message,"conversationId":conversation_id}),
		)
		.await;
		assert_eq!(queued.status, 202, "{}", body(&queued));
		let queued = body(&queued);
		let request_id = queued["requestId"].as_str().ok_or("missing request ID")?;
		let worker = Worker::new(
			app.services.queue()?,
			Arc::clone(&app.host),
			app.runtime.active_apps().job_handlers()?,
			WorkerOptions::default(),
		)?;
		assert!(matches!(
			worker
				.run_once()
				.await?
				.ok_or("no document delivery")?
				.status,
			ProcessStatus::Succeeded
		));
		let result = routes
			.dispatch(
				request(
					Method::Get,
					&format!("{conversation}/runs/{request_id}"),
					Some(&owner),
					None,
				),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(body(&result)["text"], fixture.queued.reply);
		assert_eq!(provider.uploads[0].load(Ordering::SeqCst), 1);
		drop((worker, routes));
		application.take().unwrap().close().await?;

		application = Some(open(&database, &directory, &server, "fixture-rotated").await?);
		let app = application.as_ref().unwrap();
		let routes = app.router(ORIGIN)?;
		let rotated = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"message":fixture.rotated.message,"conversationId":conversation_id}),
		)
		.await;
		assert_eq!(rotated.status, 200, "{}", body(&rotated));
		assert_eq!(body(&rotated)["text"], fixture.rotated.reply);
		let upload_receipts: i64 =
			sqlx::query_scalar("SELECT COUNT(*) FROM db3_media_provider_files WHERE file_id=?")
				.bind(&files[0])
				.fetch_one(app.services.database.pool())
				.await?;
		assert_eq!(upload_receipts, 2);
		let attachment = format!("/api/notes/{note_id}/attachments/{}", files[0]);
		let mut deletion = request(Method::Delete, &attachment, Some(&owner), None);
		deletion.headers.insert("origin".into(), ORIGIN.into());
		assert_eq!(
			routes
				.dispatch(deletion, Arc::clone(&app.host))
				.await
				.status,
			204
		);
		let removed = ask(
			app,
			&routes,
			&path,
			&owner,
			json!({"message":fixture.removed.message,"conversationId":conversation_id}),
		)
		.await;
		assert_eq!(removed.status, 200, "{}", body(&removed));
		assert_eq!(body(&removed)["text"], fixture.removed.reply);
		let history = routes
			.dispatch(
				request(Method::Get, &conversation, Some(&owner), None),
				Arc::clone(&app.host),
			)
			.await;
		assert_eq!(
			body(&history)["messages"][0],
			json!({"role":"user","text":fixture.first.message,"files":input_files})
		);
		assert!(!String::from_utf8_lossy(&history.body).contains("file-fixture-"));
		assert_eq!(provider.uploads[1].load(Ordering::SeqCst), 1);
		assert_eq!(provider.models.load(Ordering::SeqCst), 5);
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
	let close = match application.take() {
		Some(app) => app.close().await,
		None => Ok(()),
	};
	let cleanup = database.cleanup().await;
	if tokio::fs::try_exists(&directory).await.unwrap_or(false) {
		tokio::fs::remove_dir_all(directory).await?;
	}
	match result {
		Ok(result) => result?,
		Err(panic) => std::panic::resume_unwind(panic),
	}
	close?;
	cleanup
}
