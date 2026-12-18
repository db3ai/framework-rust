//! The native Responses file editor binds to a workspace disk selected by the application.

use std::{io::Cursor, sync::Arc};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;

use super::{
	AiError, AiFuture, ErrorKind, InputItem, ProviderRequest, Tool, ToolCall, ToolContext,
	AGENT_FILE_CHARACTERS,
};
use crate::storage::{PutOptions, StorageDisk, StorageError};

pub(super) const NAME: &str = "apply_patch";
pub(super) const NATIVE_CALL: &str = "@db3/apply_patch";

const MAX_OPERATION_BYTES: usize = 8 * 1024 * 1024;
const MAX_TEXT_BYTES: usize = 3 * AGENT_FILE_CHARACTERS;
const INTERRUPTED: &str = "The earlier edit has no saved result. Inspect the file before retrying.";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
	#[serde(rename = "type")]
	kind: String,
	path: String,
	diff: Option<String>,
	move_to: Option<String>,
}

/// Creates, edits and deletes files using a host-authorized workspace disk.
pub struct CodingFileEditor {
	disk: Arc<dyn StorageDisk>,
}

impl CodingFileEditor {
	/// Binds the editor to the workspace's storage capability.
	pub fn new(disk: Arc<dyn StorageDisk>) -> Self {
		Self { disk }
	}

	/// Validates an operation, reads its current text and publishes the complete new file.
	async fn apply(&self, edit: Operation) -> Result<String, String> {
		let name = coding_path(&edit.path)?;
		let destination = match edit
			.move_to
			.as_deref()
			.filter(|_| edit.kind == "update_file")
		{
			Some(path) => coding_path(path)?,
			None => name.clone(),
		};
		let current = self.read(&name).await?;
		match (edit.kind.as_str(), current.is_some()) {
			("create_file", true) => return Err(format!("{name} already exists")),
			("update_file" | "delete_file", false) => return Err(format!("{name} does not exist")),
			("create_file" | "update_file" | "delete_file", _) => {}
			_ => return Err("unsupported file edit".into()),
		}
		if edit.kind == "delete_file" {
			self.disk
				.delete(&name)
				.await
				.map_err(|_| format!("could not delete {name}"))?;
			return Ok(format!("Deleted {name}"));
		}

		let diff = edit.diff.ok_or("a file edit requires a diff")?;
		let create = edit.kind == "create_file";
		let next = super::coding_diff::apply_coding_diff(
			current.as_deref().unwrap_or_default(),
			&diff,
			create,
		)?;
		if next.len() > MAX_TEXT_BYTES {
			return Err("the edited file exceeds the text workspace limit".into());
		}
		self.disk
			.write_stream(
				&destination,
				Box::pin(Cursor::new(next.into_bytes())),
				MAX_TEXT_BYTES as u64,
				PutOptions::default(),
			)
			.await
			.map_err(|_| format!("could not write {destination}"))?;
		if create {
			return Ok(format!("Created {name}"));
		}
		if destination != name {
			self.disk
				.delete(&name)
				.await
				.map_err(|_| format!("wrote {destination} but could not remove {name}"))?;
			return Ok(format!("Moved {name} to {destination}"));
		}
		Ok(format!("Updated {name}"))
	}

	/// Opens bounded UTF-8 text and distinguishes absence from storage failures.
	async fn read(&self, path: &str) -> Result<Option<String>, String> {
		let reader = match self.disk.read_stream(path).await {
			Ok(reader) => reader,
			Err(StorageError::Missing) => return Ok(None),
			Err(_) => return Err(format!("could not read {path}")),
		};
		let mut bytes = vec![];
		let error = || format!("{path} could not be read as bounded UTF-8 text");
		reader
			.take((MAX_TEXT_BYTES + 1) as u64)
			.read_to_end(&mut bytes)
			.await
			.map_err(|_| error())?;
		if bytes.len() > MAX_TEXT_BYTES {
			return Err(error());
		}
		String::from_utf8(bytes).map(Some).map_err(|_| error())
	}
}

impl Tool for CodingFileEditor {
	/// Names the editor for discovery and tool activity.
	fn definition(&self) -> super::ToolDefinition {
		super::ToolDefinition {
			name: NAME.into(),
			description: "Create, change, move or delete files in the workspace.".into(),
			parameters: json!({"type":"object"}),
		}
	}

	/// Provides the workspace activity title.
	fn title(&self) -> Option<&str> {
		Some("Edit files")
	}

	/// Selects the Responses native declaration.
	fn native_file_editor(&self) -> bool {
		true
	}

	/// Allows the encoded context of a large edit within the ordinary tool budget.
	fn provider_argument_bytes(&self) -> Option<usize> {
		Some(MAX_OPERATION_BYTES)
	}

	/// Executes one file edit and converts workspace refusals into model-visible native results.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let result = match serde_json::from_value(arguments) {
				Ok(edit) => self.apply(edit).await,
				Err(_) => Err("Invalid file edit.".into()),
			};
			Ok(match result {
				Ok(output) => json!({"status":"completed","output":output}),
				Err(output) => json!({"status":"failed","output":output}),
			})
		})
	}

	/// Resumes an interrupted run without repeating an unacknowledged workspace edit.
	fn recover<'a>(
		&'a self,
		_arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async { Ok(Some(json!({"status":"failed","output":INTERRUPTED}))) })
	}
}

/// Validates a model-chosen file path independently of the workspace disk's containment.
fn coding_path(path: &str) -> Result<String, String> {
	let normalized = path.trim().replace('\\', "/");
	let relative = normalized.strip_prefix("./").unwrap_or(&normalized);
	let invalid = || format!("use a relative path inside the workspace: {path:?}");
	if relative.is_empty() || relative.contains('\0') || relative.as_bytes().get(1) == Some(&b':') {
		return Err(invalid());
	}
	let mut parts = vec![];
	for part in relative.split('/') {
		match part {
			"" | ".." => return Err(invalid()),
			"." => {}
			_ => parts.push(part),
		}
	}
	if parts.is_empty() {
		return Err(invalid());
	}
	Ok(parts.join("/"))
}

/// Reads a native edit identity from a completed Responses item.
pub(super) fn read_patch_call(item: &Value) -> Result<ToolCall, AiError> {
	let id = item["call_id"]
		.as_str()
		.filter(|id| !id.is_empty() && id.len() <= 200);
	if item["status"] == "completed"
		&& item["operation"].is_object()
		&& serde_json::to_vec(&item["operation"])
			.is_ok_and(|bytes| bytes.len() <= MAX_OPERATION_BYTES)
	{
		if let Some(id) = id {
			return Ok(ToolCall {
				id: id.into(),
				name: NATIVE_CALL.into(),
				arguments: item["operation"].clone(),
			});
		}
	}
	Err(AiError::new(
		ErrorKind::InvalidOutput,
		"AI provider returned an incomplete file edit",
	))
}

/// Encodes a saved workspace edit result as its original native item.
pub(super) fn patch_output_wire(id: &str, value: &Value) -> Value {
	let status = value["status"]
		.as_str()
		.filter(|status| matches!(*status, "completed" | "failed"))
		.unwrap_or("failed");
	let output = value["output"].as_str().unwrap_or(INTERRUPTED);
	json!({"type":"apply_patch_call_output","call_id":id,"status":status,"output":output})
}

impl ProviderRequest {
	/// Retains Responses when a prior turn contains an application-owned file edit.
	pub(super) fn has_patch_history(&self) -> bool {
		self.input
			.iter()
			.any(|item| matches!(item, InputItem::ApplyPatchCall { .. }))
	}
}
