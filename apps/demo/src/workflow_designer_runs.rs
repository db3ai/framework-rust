//! Durable run actions inside the Workflow Designer's administrator boundary.

use std::collections::BTreeMap;

use db3_app::flows::graph::{GraphReplay, GraphRunQuery};
use db3_app::flows::{FlowError, Values};
use db3_app::http::Response;
use serde::Deserialize;
use serde_json::json;

use super::{failure, reply, store_failure, workflow, Editor};

/// Supplies an optional input object for a run of the saved source.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
	input: Option<Values>,
}

/// Selects the accepted snapshot or the current file of the same workflow.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum DefinitionSelection {
	Original,
	Latest,
}

/// Replays accepted values unless the caller supplies a replacement input object.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayRequest {
	definition: DefinitionSelection,
	input: Option<Values>,
}

impl Editor {
	/// Lists a stable workflow identity's history without consulting its current source.
	pub(super) async fn list_runs(&self, key: &str, raw_query: Option<&str>) -> Response {
		let Some(query) = run_query(raw_query).filter(|_| valid_id(key)) else {
			return failure(400, "Check the workflow run filters.");
		};
		match self.graph.find_runs(key, &query).await {
			Ok(page) => reply(200, json!(page)),
			Err(error) => run_failure(error),
		}
	}

	/// Queues the exact authored revision accepted from the Notes source directory.
	pub(super) async fn start_run(&self, key: &str, bytes: &[u8]) -> Response {
		let Ok(body) = serde_json::from_slice::<StartRequest>(bytes) else {
			return failure(400, "Check the workflow run input.");
		};
		let stored = match workflow::find_workflow_file(self.files.clone(), key).await {
			Ok(stored) => stored,
			Err(error) => return store_failure(error),
		};
		self.accepted(
			self.graph
				.start_stored(&stored, body.input.unwrap_or_default())
				.await,
		)
		.await
	}

	/// Returns the saved source and the timeline of a valid run identity.
	pub(super) async fn run_details(&self, key: &str) -> Response {
		if !valid_id(key) {
			return failure(404, "Workflow run not found.");
		}
		match self.graph.run_details(key).await {
			Ok(details) => reply(200, json!(details)),
			Err(error) => run_failure(error),
		}
	}

	/// Admits a new linked run using the selected source and input.
	pub(super) async fn replay_run(&self, key: &str, bytes: &[u8]) -> Response {
		if !valid_id(key) {
			return failure(404, "Workflow run not found.");
		}
		let Ok(body) = serde_json::from_slice::<ReplayRequest>(bytes) else {
			return failure(400, "Choose the original or latest workflow definition.");
		};
		let result =
			match body.definition {
				DefinitionSelection::Original => {
					self.graph
						.replay(key, GraphReplay::Original, body.input)
						.await
				}
				DefinitionSelection::Latest => {
					let prior = match self.graph.run_details(key).await {
						Ok(prior) => prior,
						Err(error) => return run_failure(error),
					};
					let latest =
						match workflow::find_workflow_file(self.files.clone(), &prior.run.flow_id)
							.await
						{
							Ok(stored) if stored.graph.id == prior.run.flow_id => stored,
							Ok(_) => return store_failure(FlowError::Missing),
							Err(error) => return store_failure(error),
						};
					self.graph.replay_stored(key, &latest, body.input).await
				}
			};
		self.accepted(result).await
	}

	/// Returns the committed receipt in the shared editor response.
	async fn accepted(&self, result: Result<String, FlowError>) -> Response {
		let id = match result {
			Ok(id) => id,
			Err(error) => return run_failure(error),
		};
		match self.graph.run_details(&id).await {
			Ok(details) => reply(202, json!({"run":details.run})),
			Err(error) => run_failure(error),
		}
	}
}

/// Verifies a canonical identity before making a run lookup.
fn valid_id(key: &str) -> bool {
	ulid::Ulid::from_string(key).is_ok_and(|id| id.to_string() == key)
}

/// Parses the shared lifecycle and paging filters from the decoded query.
fn run_query(raw: Option<&str>) -> Option<GraphRunQuery> {
	let mut fields = BTreeMap::new();
	for (key, value) in url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
		if matches!(key.as_ref(), "status" | "search" | "page" | "perPage")
			&& fields.insert(key, value).is_some()
		{
			return None;
		}
	}
	let status = fields.remove("status").map(|value| value.into_owned());
	if let Some(status) = status.as_deref() {
		if !matches!(status, "" | "queued" | "running" | "completed" | "failed") {
			return None;
		}
	}
	Some(GraphRunQuery {
		status,
		search: fields.remove("search").map(|value| value.into_owned()),
		page: u64::from(page_number(
			fields.get("page").map(|value| value.as_ref()),
			1,
		)?),
		per_page: page_number(fields.get("perPage").map(|value| value.as_ref()), 20)?,
	})
}

/// Accepts a positive decimal page field across the three editions.
fn page_number(raw: Option<&str>, fallback: u32) -> Option<u32> {
	let Some(raw) = raw.filter(|value| !value.is_empty()) else {
		return Some(fallback);
	};
	if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
		return None;
	}
	raw.parse::<u32>()
		.ok()
		.filter(|value| *value > 0 && *value <= i32::MAX as u32)
}

/// Maps public validation errors without copying SQL or provider diagnostics to the client.
fn run_failure(error: FlowError) -> Response {
	match error {
		FlowError::Missing => failure(404, "Workflow run not found."),
		FlowError::Validation(_) => failure(422, "Check the workflow run input."),
		FlowError::Definition(_) => failure(422, "Check the workflow definition."),
		error => store_failure(error),
	}
}
