//! Provider-private Responses context, independent from the canonical transcript.

use super::{store::RunLease, AgentResult, AiError, AiStore, ErrorKind, InputItem, Provider};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{MySql, Row, Transaction};
use std::collections::HashSet;
use std::sync::Mutex;

const MAX_ITEM_BYTES: usize = 192 << 10;
const MAX_CONTEXT_BYTES: usize = 1 << 20;

pub(super) const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS db3_ai_model_context (
	conversation_id CHAR(26) PRIMARY KEY, through_turn BIGINT UNSIGNED NOT NULL,
	through_sequence BIGINT UNSIGNED NOT NULL, input MEDIUMBLOB NOT NULL,
	FOREIGN KEY (conversation_id) REFERENCES db3_ai_conversations(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ModelTarget {
	pub account: String,
	pub model: String,
}

/// Provider-private binding for the native receipts in an unfinished tool batch.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct HostedContinuation {
	pub provider: String,
	pub account: String,
	pub model: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ModelCheckpoint {
	pub target: ModelTarget,
	pub item: Value,
	pub tail: Vec<InputItem>,
	#[serde(default)]
	pub responses: Vec<ResponsesSpan>,
}

/// Exact provider output replacing normalized assistant items at the same input positions.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ResponsesSpan {
	pub start: usize,
	pub end: usize,
	pub items: Vec<Value>,
}

/// A complete provider response can replace the compacted prefix and append new output.
pub(super) struct ModelObservation {
	pub checkpoint: Option<ModelCheckpoint>,
	pub output: Vec<Value>,
}

impl ModelCheckpoint {
	/// Keeps only continuation snapshots that fit the local storage budget.
	pub(super) fn fits(&self) -> bool {
		serde_json::to_vec(self).is_ok_and(|data| data.len() <= MAX_CONTEXT_BYTES)
	}
}

/// Private provider-finalized state keeps legacy result JSON readable while a worker retries settlement.
#[derive(Serialize, Deserialize)]
pub(super) struct CompletedRun {
	#[serde(flatten)]
	pub result: AgentResult,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkpoint: Option<ModelCheckpoint>,
}

/// Internal per-call state installed by the agent before provider dispatch.
/// Neither serialized request audits nor application outcomes include these items.
pub struct CompactionCall {
	target: ModelTarget,
	threshold: Option<u32>,
	item: Option<Value>,
	responses: Vec<ResponsesSpan>,
	received: Mutex<Option<ModelObservation>>,
}

impl CompactionCall {
	/// Binds a request to one configured Responses model and any compatible saved prefix.
	pub(super) fn new(
		target: ModelTarget,
		threshold: Option<u32>,
		checkpoint: Option<&ModelCheckpoint>,
		responses: &[ResponsesSpan],
	) -> Self {
		Self {
			target,
			threshold,
			item: checkpoint.map(|checkpoint| checkpoint.item.clone()),
			responses: responses.to_vec(),
			received: Mutex::new(None),
		}
	}

	/// Refuses alternate model targets before any provider attempt or provider-owned upload.
	pub(super) fn allows(&self, provider: &dyn Provider, model: &str) -> bool {
		model == self.target.model
			&& provider.compaction_account().as_deref() == Some(self.target.account.as_str())
	}

	/// An optional threshold can be dropped, while opaque continuation items require their issuing account.
	pub(super) fn requires_origin(&self) -> bool {
		self.item.is_some() || !self.responses.is_empty()
	}

	/// Starts a fresh attempt without carrying an unconfirmed observation from a prior transport.
	pub(super) fn clear(&self) {
		*self.received.lock().expect("AI compaction observation") = None;
	}

	/// Reports whether the successful provider attempt returned a replacement context item.
	pub(super) fn observed_compaction(&self) -> bool {
		self.received.lock().expect("AI compaction observation")
			.as_ref().is_some_and(|observation| observation.checkpoint.is_some())
	}

	/// Adds the requested compaction rule and opaque prefix only at the authorized wire boundary.
	pub(super) fn apply(&self, body: &mut Value) -> Result<(), AiError> {
		body["store"] = json!(false);
		if let Some(threshold) = self.threshold {
			body["context_management"] =
				json!([{"type":"compaction","compact_threshold":threshold}]);
		}
		if let Some(include) = body["include"].as_array_mut() {
			include.push(json!("reasoning.encrypted_content"));
		} else {
			body["include"] = json!(["reasoning.encrypted_content"]);
		}
		let input = body["input"].as_array_mut().ok_or_else(|| {
			AiError::new(
				ErrorKind::Configuration,
				"AI compaction requires a Responses input array",
			)
		})?;
		let mut previous = input.len();
		for span in self.responses.iter().rev() {
			if span.start >= span.end || span.end > previous {
				return Err(AiError::new(
					ErrorKind::Persistence,
					"AI compaction output positions are invalid",
				));
			}
			// Exact provider spans keep image placeholders. The ordinary input contains
			// bytes reopened only after authorizing the original account and private file.
			let items = span.items.iter().map(|item| {
				if item["type"] == "image_generation_call" {
					input[span.start..span.end].iter().find(|candidate|
						candidate["type"] == "image_generation_call" && candidate["id"] == item["id"])
						.cloned().ok_or_else(|| AiError::new(ErrorKind::Persistence, "AI compaction image receipt is unavailable"))
				} else if item["type"] == "computer_call" {
					input[span.start..span.end].iter().find(|candidate|
						candidate["type"] == "computer_call" && candidate["call_id"] == item["call_id"])
						.cloned().ok_or_else(super::computer::interrupted)
				} else {
					Ok(item.clone())
				}
			}).collect::<Result<Vec<_>, _>>()?;
			input.splice(span.start..span.end, items);
			previous = span.start;
		}
		if let Some(item) = &self.item {
			input.insert(0, item.clone());
		}
		Ok(())
	}

	/// Retains the latest item only from a confirmed complete Responses payload.
	pub(super) fn observe(&self, response: &Value) -> Result<(), AiError> {
		let Some(items) = response["output"].as_array() else {
			return Ok(());
		};
		if items
			.iter()
			.any(|item| item["type"] == "message" && item["role"] != "assistant")
		{
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI provider returned an unexpected response role",
			));
		}
		let mut checkpoint = None;
		if let Some(item) = items.iter().rev().find(|item| item["type"] == "compaction") {
			if !valid_item(item) {
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider returned an invalid compaction item",
				));
			}
			checkpoint = Some(ModelCheckpoint {
				target: self.target.clone(),
				item: item.clone(),
				tail: vec![],
				responses: vec![],
			});
		}
		let output: Vec<_> = items.iter().filter_map(|item| match item["type"].as_str() {
			Some("computer_call") => Some(json!({"type":item["type"],"call_id":item["call_id"]})),
			Some("image_generation_call") if matches!(item["status"].as_str(), Some("completed" | "failed" | "incomplete")) =>
				Some(json!({"type":item["type"],"id":item["id"],"status":item["status"],"result":null})),
			Some("message" | "function_call" | "apply_patch_call" | "shell_call" | "reasoning" | "configuration_update" | "web_search_call" | "file_search_call") =>
				Some(item.clone()),
			_ => None,
		}).collect();
		if !serde_json::to_vec(&output).is_ok_and(|data| data.len() <= MAX_CONTEXT_BYTES) {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI provider's model continuation exceeds its byte limit",
			));
		}
		*self.received.lock().expect("AI compaction observation") = Some(ModelObservation {
			checkpoint,
			output,
		});
		Ok(())
	}

	/// Transfers the confirmed item to the run's model context without publishing it as an event.
	pub(super) fn take(&self) -> Option<ModelObservation> {
		self.received
			.lock()
			.expect("AI compaction observation")
			.take()
	}
}

/// Bounds the opaque envelope while retaining the provider's complete JSON item unchanged.
fn valid_item(item: &Value) -> bool {
	item["type"] == "compaction"
		&& item["encrypted_content"]
			.as_str()
			.is_some_and(|text| !text.is_empty())
		&& serde_json::to_vec(item).is_ok_and(|data| data.len() <= MAX_ITEM_BYTES)
}

/// Invocation history keeps full authorized input separate from the shorter provider view.
#[derive(Default)]
pub(super) struct ModelHistory {
	pub plain: Vec<InputItem>,
	pub later: Vec<InputItem>,
	pub plain_turn: Option<usize>,
	pub later_turn: Option<usize>,
	pub saved: Option<ModelCheckpoint>,
	pub hosted_continuation: Option<HostedContinuation>,
}

/// Watermarks capture the completed turn and the next physical transcript position.
pub(super) struct SavedContext {
	checkpoint: ModelCheckpoint,
	through_sequence: u64,
	exempt: HashSet<u64>,
}

impl ModelHistory {
	/// Keeps the authorized transcript and selects items that the saved provider has yet to see.
	pub(super) fn from_ordered(
		saved: Option<SavedContext>,
		input_sequence: u64,
		messages: impl IntoIterator<Item = (u64, InputItem)>,
	) -> Self {
		let mut history = Self::default();
		for (sequence, item) in messages {
			if sequence == input_sequence {
				history.plain_turn = Some(history.plain.len());
			}
			if saved.as_ref().is_some_and(|saved| {
				sequence >= saved.through_sequence || saved.exempt.contains(&sequence)
			}) {
				if sequence == input_sequence {
					history.later_turn = Some(history.later.len());
				}
				history.later.push(item.clone());
			}
			history.plain.push(item);
		}
		history.saved = saved.map(|saved| saved.checkpoint);
		history
	}
}

impl AiStore {
	/// Loads a private checkpoint only after the owning agent has authorized the conversation.
	pub(super) async fn saved_context(
		&self,
		id: &str,
		before: u64,
	) -> Result<Option<SavedContext>, AiError> {
		let Some(row) = sqlx::query(
			"SELECT through_turn,through_sequence,input FROM db3_ai_model_context
			WHERE conversation_id=? AND through_turn<?",
		)
		.bind(id)
		.bind(before)
		.fetch_optional(self.database.executor())
		.await
		.map_err(super::store::persistence)?
		else {
			return Ok(None);
		};
		let through_turn: u64 = row
			.try_get("through_turn")
			.map_err(super::store::persistence)?;
		let through_sequence: u64 = row
			.try_get("through_sequence")
			.map_err(super::store::persistence)?;
		let data: Vec<u8> = row.try_get("input").map_err(super::store::persistence)?;
		let checkpoint = (data.len() <= MAX_CONTEXT_BYTES)
			.then(|| serde_json::from_slice::<ModelCheckpoint>(&data).ok())
			.flatten()
			.filter(|checkpoint| valid_item(&checkpoint.item))
			.ok_or_else(|| {
				AiError::new(
					ErrorKind::Persistence,
					"saved AI compaction checkpoint is invalid",
				)
			})?;
		let exempt = sqlx::query_scalar(
			"SELECT sequence_number FROM db3_ai_queued_runs
			WHERE conversation_id=? AND sequence_number>? AND sequence_number<?",
		)
		.bind(id)
		.bind(through_turn)
		.bind(through_sequence)
		.fetch_all(self.database.executor())
		.await
		.map_err(super::store::persistence)?
		.into_iter()
		.collect();
		Ok(Some(SavedContext {
			checkpoint,
			through_sequence,
			exempt,
		}))
	}

	/// Publishes a completed continuation inside the transaction that owns the current writer.
	pub(super) async fn publish_context(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		lease: &RunLease,
		checkpoint: &ModelCheckpoint,
	) -> Result<(), AiError> {
		let data = serde_json::to_vec(checkpoint).map_err(super::store::serialization)?;
		if data.len() > MAX_CONTEXT_BYTES {
			return Ok(());
		}
		sqlx::query("INSERT INTO db3_ai_model_context (conversation_id,through_turn,through_sequence,input)
			SELECT id,?,next_sequence,? FROM db3_ai_conversations WHERE id=?
			ON DUPLICATE KEY UPDATE through_turn=VALUES(through_turn),through_sequence=VALUES(through_sequence),input=VALUES(input)")
			.bind(lease.input_sequence).bind(data).bind(&lease.conversation_id).execute(&mut **transaction).await
			.map_err(super::store::persistence)?;
		Ok(())
	}
}
