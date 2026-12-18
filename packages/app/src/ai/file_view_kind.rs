//! Scoped versioned media tools and prompt instructions for an agent.

use super::{
	AGENT_FILE_CHARACTERS, AiError, AiFuture, CallContext, ErrorKind, HostedImageCall, Tool, ToolContext,
	ToolDefinition, agent_file_target,
};
use crate::{
	media::{Media, MediaError, MediaLibrary, VersionOptions, VersionOrigin, VersionedItem},
	storage::Reader,
	views::{ViewRef, view_link},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fmt::Write, io::Cursor, sync::Arc};
use tokio::io::AsyncReadExt;

const READ_CHARACTERS: usize = 200_000;
const EXTENSIONS: &str = ".md, .html, .svg, .mmd, .csv, .json, .txt";

/// Bounds the encoded result of reading a text file up to the shared UTF-16 limit.
pub const FILE_VIEW_RESULT_BYTES: usize = 6 * READ_CHARACTERS + 4_096;

/// Application notification after a file write or deletion commits.
pub struct FileViewChange {
	pub id: String,
	pub path: String,
	pub deleted: bool,
}

/// Resolves an already authorized file library from the runtime's actor and scope.
pub trait FileViewScope: Send + Sync {
	/// Rechecks application ownership before returning the managed library.
	fn library<'a>(&'a self, context: &'a CallContext) -> AiFuture<'a, MediaLibrary>;

	/// Selects the default disk for new versions. Previous versions retain their recorded disk.
	fn disk(&self) -> Option<&str> {
		None
	}

	/// Receives the committed change for app-owned invalidation or notifications.
	fn changed<'a>(&'a self, _context: &'a CallContext, _item: FileViewChange) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}
}

/// Provides the shared `file` view tools over an app-selected media library.
#[derive(Clone)]
pub struct FileViewKind {
	media: Arc<Media>,
	scope: Arc<dyn FileViewScope>,
}

impl FileViewKind {
	/// Binds the media manager and the scope resolver used by every tool and instruction build.
	pub fn new(media: Arc<Media>, scope: Arc<dyn FileViewScope>) -> Self {
		Self { media, scope }
	}

	/// Publishes a verified provider image into the authorized workspace with a stable version receipt.
	pub async fn store_hosted_image(&self, context: &ToolContext, image: &HostedImageCall) -> Result<Value, AiError> {
		let library = self.scope.library(&context.call).await?;
		let origin = write_origin(context).ok_or_else(|| AiError::new(ErrorKind::Request, "workspace images require a tracked run"))?;
		let format = image.output_format.as_deref().ok_or_else(|| AiError::new(ErrorKind::InvalidOutput, "hosted image format is unavailable"))?;
		let digest = format!("{:x}", Sha256::digest(format!("{}\0{}", origin.run, context.call_id).as_bytes()));
		let path = format!("/generated/{}.{format}", &digest[..24]);
		let (item, created) = self.media.store_item_version_with(
			&library, &path, &format!("image/{format}"), Box::pin(Cursor::new(image.bytes.clone())),
			super::hosted_image::MAX_IMAGE_BYTES as u64,
			VersionOptions { disk: self.scope.disk(), origin: Some(&origin) },
		).await.map_err(media_failure)?;
		if !item.recovered {
			self.changed(&context.call, &item, false).await?;
		}
		Ok(file_write_result(&item, created))
	}

	/// Reads the saved generated raster from the exact revision in the current private library.
	pub async fn load_hosted_image(&self, context: &ToolContext, image: &HostedImageCall) -> Result<Arc<[u8]>, AiError> {
		let invalid = || AiError::new(ErrorKind::InvalidOutput, "the saved hosted image is unavailable");
		let stored = image.stored.as_ref().ok_or_else(invalid)?;
		let path = stored["path"].as_str().ok_or_else(invalid)?;
		let version = stored["version"].as_str().ok_or_else(invalid)?;
		let library = self.scope.library(&context.call).await?;
		let item = self.media.find_item_version(&library, path, Some(version)).await.map_err(|_| invalid())?;
		let mut bytes = Vec::new();
		self.media.read_file(&library, &item.file.id).await.map_err(|_| invalid())?
			.take((super::hosted_image::MAX_IMAGE_BYTES + 1) as u64)
			.read_to_end(&mut bytes).await.map_err(|_| invalid())?;
		Ok(bytes.into())
	}

	/// Describes stable view links and includes at most 40 file names within the admitted scope.
	pub async fn instructions(&self, context: &CallContext) -> Result<String, AiError> {
		let library = self.scope.library(context).await?;
		let items = self
			.media
			.list_versioned_items(&library, 41)
			.await
			.map_err(media_failure)?;
		let mut instructions = "Files for this work live in the workspace. Write plans, diagrams, tables or prototypes with file_write. Writing an existing path adds a version. Show a file as [label](view:file/id), and pin an earlier version with @version. Use file_delete only when the person asks.\n".to_owned();
		if items.is_empty() {
			instructions.push_str("- No files yet.");
		}
		for item in items.iter().take(40) {
			let _ = writeln!(
				instructions,
				"- {} ({}): {}",
				item.path,
				item.file.mime_type,
				file_link(&item.id)
			);
		}
		if items.len() > 40 {
			instructions.push_str("- Older files: file_list.");
		}
		Ok(instructions)
	}

	/// Registers the portable write, read, list and delete tools with an ordinary agent.
	pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
		[
			Operation::Write,
			Operation::Read,
			Operation::List,
			Operation::Delete,
		]
		.into_iter()
		.map(|operation| {
			Arc::new(FileTool {
				kind: self.clone(),
				operation,
			}) as Arc<dyn Tool>
		})
		.collect()
	}

	/// Writes validated text and records the root request supplied by the agent runtime.
	async fn write(
		&self,
		library: &MediaLibrary,
		input: Value,
		context: &ToolContext,
	) -> Result<Value, AiError> {
		let input: FileWrite = serde_json::from_value(input).map_err(invalid_arguments)?;
		if input.content.encode_utf16().count() > AGENT_FILE_CHARACTERS {
			return Ok(rejected("Supply a path and bounded text content."));
		}
		let Some((path, mime_type)) = agent_file_target(&input.path) else {
			return Ok(rejected(&format!(
				"Use a path inside the files, ending in {EXTENSIONS}."
			)));
		};
		let origin = write_origin(context);
		let (item, created) = self
			.media
			.store_item_version_with(
				library,
				&path,
				mime_type,
				Box::pin(Cursor::new(input.content.into_bytes())),
				(3 * AGENT_FILE_CHARACTERS) as u64,
				VersionOptions {
					disk: self.scope.disk(),
					origin: origin.as_ref(),
				},
			)
			.await
			.map_err(media_failure)?;
		if !item.recovered {
			self.changed(&context.call, &item, false).await?;
		}
		Ok(file_write_result(&item, created))
	}

	/// Repairs a missing result from the published revision without replaying writes or callbacks.
	async fn recover_write(
		&self,
		input: Value,
		context: &ToolContext,
	) -> Result<Option<Value>, AiError> {
		let Some(origin) = write_origin(context) else {
			return Ok(None);
		};
		let Some((path, _)) = input
			.get("path")
			.and_then(Value::as_str)
			.and_then(agent_file_target)
		else {
			return Ok(None);
		};
		let library = self.scope.library(&context.call).await?;
		let result = self
			.media
			.recover_item_version(&library, &origin, &path)
			.await
			.map_err(media_failure)?;
		Ok(result.map(|(item, created)| file_write_result(&item, created)))
	}

	/// Opens a pinned revision only inside the item's authorized library and bounds decoded text.
	async fn read(&self, library: &MediaLibrary, input: Value) -> Result<Value, AiError> {
		let input: FileRead = serde_json::from_value(input).map_err(invalid_arguments)?;
		if input.file.encode_utf16().count() > 300
			|| input
				.version
				.as_deref()
				.is_some_and(|version| version.encode_utf16().count() > 26)
		{
			return Ok(rejected("Supply a file and an optional revision ID."));
		}
		let Some(mut item) = self.find(library, &input.file, None).await? else {
			return Ok(rejected("No file has that path or id. Use file_list."));
		};
		if let Some(version) = input
			.version
			.as_deref()
			.filter(|version| !version.is_empty() && *version != item.file.id)
		{
			let Some(pinned) = self.find(library, &item.id, Some(version)).await? else {
				return Ok(rejected("That file has no such version."));
			};
			item = pinned;
		}
		let mime_type = item.file.mime_type.as_str();
		if !mime_type.starts_with("text/")
			&& !mime_type.ends_with("+xml")
			&& !mime_type.ends_with("/json")
		{
			return Ok(
				json!({"path":item.path,"type":mime_type,"error":"This file is not text. Attached spreadsheets can be read with read_attached_rows."}),
			);
		}
		let reader = self
			.media
			.read_file(library, &item.file.id)
			.await
			.map_err(media_failure)?;
		let (text, truncated) = read_text(reader).await?;
		Ok(
			json!({"path":item.path,"type":mime_type,"version":item.file.id,"text":text,"truncated":truncated}),
		)
	}

	/// Lists current file projections without exposing disk paths or private run metadata.
	async fn list(&self, library: &MediaLibrary) -> Result<Value, AiError> {
		let files: Vec<_> = self.media.list_versioned_items(library, 200).await.map_err(media_failure)?
			.into_iter().map(|item| {
				let updated_at = chrono::DateTime::from_timestamp_millis(item.changed_at)
					.map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
				json!({"path":item.path,"link":file_link(&item.id),"type":item.file.mime_type,"updatedAt":updated_at})
			}).collect();
		Ok(json!({"files":files}))
	}

	/// Deletes by the stable identity selected within the admitted workspace.
	async fn delete(
		&self,
		library: &MediaLibrary,
		input: Value,
		call: &CallContext,
	) -> Result<Value, AiError> {
		let input: FileTarget = serde_json::from_value(input).map_err(invalid_arguments)?;
		if input.file.encode_utf16().count() > 300 {
			return Ok(rejected("Supply a file to delete."));
		}
		let Some(item) = self.find(library, &input.file, None).await? else {
			return Ok(rejected("No file has that path or id."));
		};
		self.media
			.delete_versioned_item(library, &item.id)
			.await
			.map_err(media_failure)?;
		self.changed(call, &item, true).await?;
		Ok(json!({"deleted":item.path}))
	}

	/// Selects a current or pinned file by portable view ID or normalized logical path.
	async fn find(
		&self,
		library: &MediaLibrary,
		input: &str,
		version: Option<&str>,
	) -> Result<Option<VersionedItem>, AiError> {
		let canonical;
		let selector = if ulid::Ulid::from_string(input).is_ok() {
			input
		} else {
			canonical = normalized_path(input);
			&canonical
		};
		match self
			.media
			.find_item_version(library, selector, version)
			.await
		{
			Ok(item) => Ok(Some(item)),
			Err(MediaError::Missing) => Ok(None),
			Err(error) => Err(media_failure(error)),
		}
	}

	/// Sends an application notification once the effect is visible to subsequent requests.
	async fn changed(
		&self,
		call: &CallContext,
		item: &VersionedItem,
		deleted: bool,
	) -> Result<(), AiError> {
		self.scope
			.changed(
				call,
				FileViewChange {
					id: item.id.clone(),
					path: item.path.clone(),
					deleted,
				},
			)
			.await
	}
}

#[derive(Clone, Copy)]
enum Operation {
	Write,
	Read,
	List,
	Delete,
}

struct FileTool {
	kind: FileViewKind,
	operation: Operation,
}

impl Tool for FileTool {
	/// Advertises the portable schema for the registered operation.
	fn definition(&self) -> ToolDefinition {
		let (name, description, properties, required) = match self.operation {
			Operation::Write => (
				"file_write",
				"Create a text file or save a new version at its path.",
				json!({"path":{"type":"string","maxLength":300},"content":{"type":"string","maxLength":AGENT_FILE_CHARACTERS}}),
				json!(["path", "content"]),
			),
			Operation::Read => (
				"file_read",
				"Read a text file by path or ID, optionally at an older version.",
				json!({"file":{"type":"string","maxLength":300},"version":{"type":["string","null"],"maxLength":26}}),
				json!(["file", "version"]),
			),
			Operation::List => (
				"file_list",
				"List files, most recently changed first, with their links.",
				json!({}),
				json!([]),
			),
			Operation::Delete => (
				"file_delete",
				"Delete a file and all its versions. Only when the person asked.",
				json!({"file":{"type":"string","maxLength":300}}),
				json!(["file"]),
			),
		};
		ToolDefinition {
			name: name.into(),
			description: description.into(),
			parameters: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
		}
	}

	/// Names the tool in conversation activity.
	fn title(&self) -> Option<&str> {
		Some(match self.operation {
			Operation::Write => "Write file",
			Operation::Read => "Read file",
			Operation::List => "List files",
			Operation::Delete => "Delete file",
		})
	}

	/// Allows the provider to deliver a bounded whole-file argument in a single event.
	fn provider_argument_bytes(&self) -> Option<usize> {
		matches!(self.operation, Operation::Write).then_some(6 * AGENT_FILE_CHARACTERS + 10_000)
	}

	/// Runs the operation only after the application resolves a library for the trusted actor.
	fn execute<'a>(&'a self, input: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let library = self.kind.scope.library(&context.call).await?;
			match self.operation {
				Operation::Write => self.kind.write(&library, input, &context).await,
				Operation::Read => self.kind.read(&library, input).await,
				Operation::List => self.kind.list(&library).await,
				Operation::Delete => self.kind.delete(&library, input, &context.call).await,
			}
		})
	}

	/// Reacquires scoped reads and committed write receipts after interruption.
	fn recover<'a>(&'a self, input: Value, context: ToolContext) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move {
			match self.operation {
				Operation::Read | Operation::List => self.execute(input, context).await.map(Some),
				Operation::Write => self.kind.recover_write(input, &context).await,
				Operation::Delete => Ok(None),
			}
		})
	}
}

/// Gets the stable writer identity from the actual tracked tool execution.
fn write_origin(context: &ToolContext) -> Option<VersionOrigin> {
	let (conversation, run) = context
		.call
		.conversation_id
		.as_ref()
		.zip(context.call.root_request_id.as_ref())?;
	Some(VersionOrigin {
		conversation: conversation.clone(),
		run: run.clone(),
		call_id: Some(context.call_id.clone()),
	})
}

/// Uses the original stable item, revision ID and creation flag for every delivery.
fn file_write_result(item: &VersionedItem, created: bool) -> Value {
	json!({"path":item.path,"link":file_link(&item.id),"version":item.file.id,"created":created})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileWrite {
	path: String,
	content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileRead {
	file: String,
	version: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileTarget {
	file: String,
}

/// Treats paths as library keys and resolves relative segments without opening a host path.
fn normalized_path(value: &str) -> String {
	let mut segments = Vec::new();
	for segment in value.trim().split('/') {
		match segment {
			"" | "." => (),
			".." => {
				segments.pop();
			}
			_ => segments.push(segment),
		}
	}
	format!("/{}", segments.join("/"))
}

/// Formats a persistence-issued ID as a portable file view target.
fn file_link(id: &str) -> String {
	view_link(ViewRef {
		kind: "file",
		id,
		version: None,
	})
	.unwrap_or_default()
}

/// Bounds UTF-16 without splitting a Unicode scalar at the read boundary.
async fn read_text(reader: Reader) -> Result<(String, bool), AiError> {
	let mut bytes = Vec::new();
	reader
		.take((3 * READ_CHARACTERS + 7) as u64)
		.read_to_end(&mut bytes)
		.await
		.map_err(|_| AiError::new(ErrorKind::Tool, "The workspace file could not be read."))?;
	let text = String::from_utf8_lossy(&bytes);
	let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
	let mut remaining = READ_CHARACTERS;
	for (index, character) in text.char_indices() {
		let Some(next) = remaining.checked_sub(character.len_utf16()) else {
			return Ok((text[..index].to_owned(), true));
		};
		remaining = next;
	}
	Ok((text.to_owned(), false))
}

/// Converts a domain validation failure into the portable tool result.
fn rejected(message: &str) -> Value {
	json!({"error":message})
}

/// Keeps deserialization details and supplied arguments out of the saved tool failure.
fn invalid_arguments(_: serde_json::Error) -> AiError {
	AiError::new(ErrorKind::Tool, "Invalid workspace file tool arguments.")
}

/// Keeps database details and private storage paths out of provider-visible errors.
fn media_failure(_: MediaError) -> AiError {
	AiError::new(
		ErrorKind::Tool,
		"The workspace file operation could not be completed.",
	)
}
