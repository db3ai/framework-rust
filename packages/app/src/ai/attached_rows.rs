//! The per-conversation allowlist and model-facing spreadsheet page tool.

use super::{
	AiError, AiFuture, CallContext, ErrorKind, InputItem, Tool, ToolContext, ToolDefinition,
};
use crate::media::{MediaRows, RowsInput};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::{Arc, RwLock};

pub(super) const NAME: &str = "read_attached_rows";
const MAX_ROWS: usize = 200;

/// Opens a spreadsheet only after reauthorizing it for the application's current actor and scope.
pub trait AttachedRowsReader: Send + Sync {
	/// Returns the file name and page, or no match when the attachment is gone or unsupported.
	fn read<'a>(
		&'a self,
		id: &'a str,
		input: RowsInput,
		context: &'a CallContext,
	) -> AiFuture<'a, Option<(String, MediaRows)>>;
}

pub(super) struct AttachedRows {
	reader: Arc<dyn AttachedRowsReader>,
	files: RwLock<HashSet<String>>,
	result_limit: usize,
}

impl AttachedRows {
	/// Offers the tool at admission only when the run starts with conversation attachments.
	pub(super) fn for_history(
		reader: Arc<dyn AttachedRowsReader>,
		history: &[InputItem],
		result_limit: usize,
	) -> Option<Self> {
		let mut files = HashSet::new();
		include(&mut files, history);
		if files.is_empty() {
			return None;
		}
		Some(Self {
			reader,
			files: RwLock::new(files),
			result_limit,
		})
	}

	/// Adds only durable user file references as steering is accepted into the run.
	pub(super) fn add_steering(&self, input: &[InputItem]) {
		include(
			&mut self.files.write().expect("attached spreadsheet allowlist"),
			input,
		);
	}
}

/// Records file IDs only from user messages, keeping model and tool output outside the allowlist.
fn include(files: &mut HashSet<String>, input: &[InputItem]) {
	for item in input {
		if let InputItem::UserFiles {
			files: attached, ..
		} = item
		{
			files.extend(attached.iter().cloned());
		}
	}
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
	file: String,
	sheet: Option<String>,
	from: usize,
	count: usize,
}

impl Tool for AttachedRows {
	/// Describes the same one-based page request as the other editions.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: NAME.into(),
			description: "Reads up to 200 rows of a CSV, TSV or Excel file attached to this conversation. Excel formulas return saved results and dates return day numbers.".into(),
			parameters: json!({
				"type":"object","properties":{
					"file":{"type":"string","maxLength":40},
					"sheet":{"type":["string","null"],"maxLength":200},
					"from":{"type":"integer","minimum":1},
					"count":{"type":"integer","minimum":1,"maximum":MAX_ROWS}
				},
				"required":["file","sheet","from","count"],"additionalProperties":false
			}),
		}
	}

	/// Gives model and app observers a short label for the read.
	fn title(&self) -> Option<&str> {
		Some("Read spreadsheet rows")
	}

	/// Returns only pages from attached and currently authorized managed files.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let arguments: Arguments = serde_json::from_value(arguments)
				.map_err(|_| AiError::new(ErrorKind::Tool, "Invalid spreadsheet page."))?;
			if !self
				.files
				.read()
				.expect("attached spreadsheet allowlist")
				.contains(&arguments.file)
			{
				return Ok(
					json!({"error":"No file with that id is attached to this conversation."}),
				);
			}
			let input = RowsInput {
				sheet: arguments.sheet.filter(|name| !name.is_empty()),
				from: arguments.from,
				count: arguments.count,
			};
			let (name, page) = match self
				.reader
				.read(&arguments.file, input, &context.call)
				.await
			{
				Ok(Some(result)) => result,
				Ok(None) => {
					return Ok(
						json!({"error":"That file is not a CSV, TSV or Excel file, or it was deleted."}),
					)
				}
				Err(failure)
					if matches!(failure.kind, ErrorKind::Cancelled | ErrorKind::Timeout) =>
				{
					return Err(failure)
				}
				Err(failure) => return Ok(json!({"error":failure.message})),
			};
			let rows: Vec<_> = page
				.rows
				.into_iter()
				.map(|row| {
					let mut values = Vec::with_capacity(row.cells.len() + 1);
					values.push(json!(row.row));
					values.extend(row.cells.into_iter().map(Value::String));
					values
				})
				.collect();
			let mut result = json!({"file":name,"rows":rows,"more":page.more});
			if !page.sheets.is_empty() {
				result["sheet"] = json!(page.sheet);
				result["sheets"] = json!(page.sheets);
			}
			if serde_json::to_vec(&result).is_ok_and(|body| body.len() > self.result_limit) {
				return Ok(
					json!({"error":"The spreadsheet page is too large. Request fewer rows."}),
				);
			}
			Ok(result)
		})
	}

	/// Repeats the authorized, read-only lookup after interrupted execution.
	fn recover<'a>(
		&'a self,
		arguments: Value,
		context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move { self.execute(arguments, context).await.map(Some) })
	}
}
