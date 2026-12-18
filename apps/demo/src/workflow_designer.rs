//! Administrator-only version 2 source editing over the running Notes workflow service.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use db3_app::auth::{Auth, AuthError};
use db3_app::flows::graph::{
	DurableGraph, FileGraphDefinitionStore, GraphDefinition, GraphDefinitionError,
	GraphDefinitionWriteOptions,
};
use db3_app::flows::FlowError;
use db3_app::http::{path_parameters, Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{session_token_header, workflow, DemoApplication, DemoResult};

#[path = "workflow_designer_runs.rs"]
mod runs;

const CATALOGUE: &str = "/api/workflow-designer/flows";
const LIMIT: usize = 260 * 1024;
const SESSION_AGE: Duration = Duration::from_secs(15 * 60);
const CONTENT_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'";

/// The same standalone browser entry and compiled assets used by the other Notes editions.
#[derive(Deserialize)]
struct Assets {
	page: String,
	style: String,
	script: String,
}

/// An authorized Notes host pairing its editable directory with its durable graph service.
struct Editor {
	auth: Arc<Auth>,
	id: String,
	email: String,
	origin: String,
	files: FileGraphDefinitionStore,
	graph: Arc<DurableGraph>,
	assets: Assets,
}

/// One exact editor operation mounted within the same authenticated boundary.
#[derive(Clone, Copy)]
enum Action {
	Page,
	Style,
	Script,
	Catalogue,
	Definition,
	Save,
	Runs,
	Run,
	Details,
	Replay,
}

/// The editor can replace one permitted source by the revision that it read.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Draft {
	definition: Value,
	expected_revision: Option<String>,
}

impl DemoApplication {
	/// Makes the shared designer available only with an administrator and a durable source directory.
	pub fn mount_workflow_designer(
		&self,
		router: &mut Router,
		origin: &str,
		id: &str,
		email: &str,
	) -> DemoResult {
		let (Some(files), Some(graph)) = (&self.workflow_files, &self.webhooks) else {
			return Ok(());
		};
		let id = id.trim();
		if id.is_empty() {
			return Ok(());
		}
		if !ulid::Ulid::from_string(id).is_ok_and(|value| value.to_string() == id) {
			return Err("Workflow editing requires an APP_ADMIN_USER_ID user ULID.".into());
		}
		let editor = Arc::new(Editor {
			auth: self.services.auth.clone(),
			id: id.into(),
			email: email.trim().into(),
			origin: origin.into(),
			files: files.clone(),
			graph: graph.clone(),
			assets: serde_json::from_str(include_str!(
				"../assets/notes/workflow-designer-assets.json"
			))?,
		});
		for (method, path, action) in [
			(Method::Get, "/notes/workflows", Action::Page),
			(
				Method::Get,
				"/assets/notes-workflows/editor.css",
				Action::Style,
			),
			(
				Method::Get,
				"/assets/notes-workflows/editor.mjs",
				Action::Script,
			),
			(Method::Get, CATALOGUE, Action::Catalogue),
			(
				Method::Get,
				"/api/workflow-designer/flows/:key",
				Action::Definition,
			),
			(
				Method::Put,
				"/api/workflow-designer/flows/:key",
				Action::Save,
			),
			(
				Method::Get,
				"/api/workflow-designer/flows/:key/runs",
				Action::Runs,
			),
			(
				Method::Post,
				"/api/workflow-designer/flows/:key/runs",
				Action::Run,
			),
			(
				Method::Get,
				"/api/workflow-designer/runs/:key",
				Action::Details,
			),
			(
				Method::Post,
				"/api/workflow-designer/runs/:key/replay",
				Action::Replay,
			),
		] {
			let editor = editor.clone();
			let runtime = self.runtime.clone();
			router.route_with_body_limit(method, path, LIMIT, move |request, host| {
				let editor = editor.clone();
				let runtime = runtime.clone();
				async move {
					let Ok(_permit) = runtime.enter() else {
						return Ok(failure(503, "Application is unavailable."));
					};
					if matches!(request.method, Method::Put | Method::Post)
						&& request.headers.get("origin") != Some(&editor.origin)
					{
						return Ok(failure(403, "Request origin is not allowed."));
					}
					if let Err(refusal) = editor.authorize(&request).await {
						return Ok(refusal);
					}
					let key = path_parameters(&host)
						.and_then(|parameters| parameters.get("key").cloned());
					Ok(editor
						.handle(action, key.as_deref().unwrap_or_default(), &request)
						.await)
				}
			})?;
		}
		Ok(())
	}
}

impl Editor {
	/// Checks the configured verified account and the same recent-session window as Notes admin.
	async fn authorize(&self, request: &Request) -> Result<(), Response> {
		let Some(token) = request
			.headers
			.get("cookie")
			.and_then(|header| session_token_header(header))
		else {
			return Err(failure(401, "Please sign in."));
		};
		match self
			.auth
			.authenticate_recent_token(&token, SESSION_AGE)
			.await
		{
			Ok(Some(user))
				if user.id == self.id
					&& user.email_verified_at.is_some()
					&& (self.email.is_empty() || user.email.eq_ignore_ascii_case(&self.email)) =>
			{
				Ok(())
			}
			Ok(Some(_)) | Err(AuthError::SessionStale) => Err(failure(
				403,
				"Workflow editing requires the configured administrator and a recent sign-in.",
			)),
			Ok(None) => Err(failure(401, "Please sign in.")),
			Err(error) => {
				eprintln!("Notes Workflow Designer authentication failed: {error}");
				Err(failure(503, "Workflow editing is unavailable."))
			}
		}
	}

	/// Dispatches one authenticated action to the mounted source or browser asset.
	async fn handle(&self, action: Action, key: &str, request: &Request) -> Response {
		match action {
			Action::Page => asset("text/html; charset=utf-8", &self.assets.page, true),
			Action::Style => asset("text/css; charset=utf-8", &self.assets.style, false),
			Action::Script => asset("text/javascript; charset=utf-8", &self.assets.script, false),
			Action::Catalogue => self.catalogue().await,
			Action::Definition => self.definition(key).await,
			Action::Save => self.save(key, &request.body).await,
			Action::Runs => self.list_runs(key, request.query.as_deref()).await,
			Action::Run => self.start_run(key, &request.body).await,
			Action::Details => self.run_details(key).await,
			Action::Replay => self.replay_run(key, &request.body).await,
		}
	}

	/// Loads the current source contracts alongside declarations registered in the running service.
	async fn catalogue(&self) -> Response {
		let records = match workflow::workflow_files(self.files.clone()).await {
			Ok(records) => records,
			Err(error) => return store_failure(error),
		};
		let flows: Vec<_> = records.into_iter().map(|record| {
			let mut outputs = record.definition.get("outputs").and_then(Value::as_object).cloned().unwrap_or_default();
			for output in outputs.values_mut().filter_map(Value::as_object_mut) {
				output.remove("value");
			}
			let mut summary = json!({
				"id": record.graph.id, "name": record.graph.name, "path": record.path, "revision": record.revision,
				"inputs": record.definition["inputs"], "outputs": outputs,
			});
			if let Some(title) = record.graph.title {
				summary["title"] = Value::String(title);
			}
			if let Some(description) = record.graph.description {
				summary["description"] = Value::String(description);
			}
			summary
		}).collect();
		reply(
			200,
			json!({ "flows": flows, "blocks": self.graph.block_metadata() }),
		)
	}

	/// Reads and validates exactly the source that an operator is editing.
	async fn definition(&self, key: &str) -> Response {
		let stored = match workflow::find_workflow_file(self.files.clone(), key).await {
			Ok(stored) => stored,
			Err(error) => return store_failure(error),
		};
		match self.graph.check_definition(stored.graph.clone()).await {
			Ok(()) => reply(200, json!(stored)),
			Err(error) => invalid(error),
		}
	}

	/// Checks the route identity, revision and graph before an atomic source write.
	async fn save(&self, key: &str, bytes: &[u8]) -> Response {
		let invalid_envelope = || {
			failure(
				400,
				"Check the workflow ID, revision and submitted definition.",
			)
		};
		let Ok(draft) = serde_json::from_slice::<Draft>(bytes) else {
			return invalid_envelope();
		};
		let Ok(graph) = serde_json::from_value::<GraphDefinition>(draft.definition.clone()) else {
			return invalid_envelope();
		};
		if graph.id != key
			|| graph.schema_version != 2
			|| draft
				.expected_revision
				.as_ref()
				.is_some_and(|revision| !is_revision(revision))
		{
			return invalid_envelope();
		}
		if let Err(error) = self.graph.check_definition(graph).await {
			return invalid(error);
		}
		let files = self.files.clone();
		let saved = tokio::task::spawn_blocking(move || {
			files.write(
				draft.definition,
				GraphDefinitionWriteOptions {
					create_only: draft.expected_revision.is_none(),
					expected_revision: draft.expected_revision,
					unique_name: true,
					..Default::default()
				},
			)
		})
		.await;
		match saved {
			Ok(Ok(record)) => reply(200, json!(record)),
			Ok(Err(error)) => store_failure(error),
			Err(error) => {
				eprintln!("Notes Workflow Designer save task failed: {error}");
				failure(503, "Workflow editing is unavailable.")
			}
		}
	}
}

/// Validates that an optional expected revision is an SHA-256 hex digest.
fn is_revision(revision: &str) -> bool {
	revision.len() == 64
		&& revision
			.bytes()
			.all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Returns only the structured graph compiler issues intended for an operator.
fn invalid(error: GraphDefinitionError) -> Response {
	reply(
		422,
		json!({
			"error": "invalid_definition",
			"message": "Check the workflow definition.",
			"issues": error.issues.into_iter().map(|issue| json!({"path": issue.path, "message": issue.message})).collect::<Vec<_>>(),
		}),
	)
}

/// Maps public lifecycle and revision errors without exposing the private source location.
fn store_failure(error: FlowError) -> Response {
	match error {
		FlowError::Missing => failure(404, "Workflow not found."),
		FlowError::Revision => reply(
			409,
			json!({
				"error": "definition_conflict", "message": "Workflow source changed. Reopen the flow before saving.",
			}),
		),
		error => {
			eprintln!("Notes Workflow Designer source operation failed: {error}");
			failure(503, "Workflow editing is unavailable.")
		}
	}
}

/// Delivers an embedded browser resource under the private Notes origin.
fn asset(content_type: &str, content: &str, is_page: bool) -> Response {
	let mut headers = BTreeMap::from([
		("content-type".into(), content_type.into()),
		("cache-control".into(), "private, no-store".into()),
		("x-content-type-options".into(), "nosniff".into()),
	]);
	if is_page {
		headers.insert("content-security-policy".into(), CONTENT_POLICY.into());
	}
	Response {
		status: 200,
		headers,
		body: content.as_bytes().to_vec(),
	}
}

/// Returns an uncached JSON error for an editor request.
fn failure(status: u16, message: &str) -> Response {
	reply(status, json!({ "message": message }))
}

/// Prevents shared caches from retaining any private editor response.
fn reply(status: u16, body: Value) -> Response {
	let mut response = Response::json(status, body.to_string());
	response
		.headers
		.insert("cache-control".into(), "private, no-store".into());
	response
}
