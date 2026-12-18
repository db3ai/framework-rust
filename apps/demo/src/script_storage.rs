//! Named storage operations in the trusted Notes console.

use std::{future::poll_fn, path::PathBuf, sync::Arc};

use db3_app::{
	cli::ScriptMethod,
	storage::{StorageDisk, StorageError},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{AttachmentStorage, DemoResult, attachment_routes::{parse_attachment_limit, raw_attachment_limit}};

const CONSOLE_LIST_LIMIT: usize = 1000;

/// Parameters of the console's local disk operations.
#[derive(Deserialize)]
struct Request {
	disk: String,
	operation: String,
	#[serde(default)]
	path: String,
	#[serde(default)]
	to: String,
	#[serde(default)]
	deep: bool,
	#[serde(rename = "maxBytes")]
	max_bytes: Option<u64>,
}

/// Disk-relative file selected for a deletion with a reported result.
#[derive(Deserialize)]
struct DeleteRequest {
	disk: String,
	path: String,
}

/// Selects a directory in a named disk for a bounded console preview.
#[derive(Deserialize)]
struct ListRequest {
	disk: String,
	#[serde(default)]
	path: String,
	#[serde(default)]
	deep: bool,
}

/// A console row with only the metadata available from the listing.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListEntry {
	path: String,
	directory: bool,
	#[serde(skip_serializing_if = "Option::is_none")]
	size: Option<u64>,
	#[serde(skip_serializing_if = "Option::is_none")]
	last_modified_ms: Option<u64>,
	#[serde(skip_serializing_if = "Option::is_none")]
	mime_type: Option<String>,
}

/// A bounded listing and an indication that one or more entries were omitted.
#[derive(Serialize)]
struct Listing {
	entries: Vec<ListEntry>,
	truncated: bool,
}

/// Registers storage discovery without initializing any declared disk.
pub(super) fn disk_inventory_method(storage: Result<AttachmentStorage, String>) -> ScriptMethod {
	Arc::new(move |_| {
		let storage = storage.clone();
		Box::pin(async move {
			serde_json::to_value(storage?.disk_inventory()).map_err(|error| error.to_string())
		})
	})
}

/// Opens the same host-provided disk declarations as Notes when the operator uses storage.
pub(super) fn local_storage_method(storage: Result<AttachmentStorage, String>) -> ScriptMethod {
	Arc::new(move |input| {
		let storage = storage.clone();
		Box::pin(async move {
			execute(&storage?, serde_json::from_value(input).map_err(|error| error.to_string())?)
				.await
				.map_err(|error| error.to_string())
		})
	})
}

/// Registers a bounded listing across the named disks available to the Notes console.
pub(super) fn list_files_method(storage: Result<AttachmentStorage, String>) -> ScriptMethod {
	Arc::new(move |input| {
		let storage = storage.clone();
		Box::pin(async move {
			let request: ListRequest = serde_json::from_value(input).map_err(|error| error.to_string())?;
			let disk = storage?.storage.disk(&request.disk).await.map_err(|error| error.to_string())?;
			let listing = list_files(disk.as_ref(), &request.path, request.deep, Some(CONSOLE_LIST_LIMIT))
				.await.map_err(|error| error.to_string())?;
			serde_json::to_value(listing).map_err(|error| error.to_string())
		})
	})
}

/// Registers deletion across the named disks available to the Notes console.
pub(super) fn delete_file_method(storage: Result<AttachmentStorage, String>) -> ScriptMethod {
	Arc::new(move |input| {
		let storage = storage.clone();
		Box::pin(async move {
			let request: DeleteRequest = serde_json::from_value(input).map_err(|error| error.to_string())?;
			delete_file(&storage?, request).await.map_err(|error| error.to_string())
		})
	})
}

/// Creates one lazy set of storage bindings for the console session.
pub(super) fn console_storage() -> Result<AttachmentStorage, String> {
	let directory = std::env::var_os("DB3_DEMO_DATA_ROOT")
		.map(PathBuf::from)
		.unwrap_or_else(|| std::env::temp_dir().join("db3-rust-demo"));
	AttachmentStorage::prepare_from_environment(&directory.join("files")).map_err(|error| error.to_string())
}

/// Deletes a file through the selected disk and returns its observed presence.
async fn delete_file(storage: &AttachmentStorage, request: DeleteRequest) -> DemoResult<Value> {
	let disk = storage.storage.disk(&request.disk).await?;
	Ok(Value::Bool(disk.delete(&request.path).await?))
}

/// Projects the listing lazily and releases the stream once the console has enough rows.
async fn list_files(disk: &dyn StorageDisk, path: &str, deep: bool, limit: Option<usize>) -> Result<Listing, StorageError> {
	let mut files = disk.list(path, deep).await?;
	let mut listing = Listing { entries: Vec::new(), truncated: false };
	while let Some(file) = poll_fn(|context| files.as_mut().poll_next(context)).await {
		let entry = file?;
		if limit == Some(listing.entries.len()) {
			listing.truncated = true;
			break;
		}
		listing.entries.push(ListEntry {
			size: entry.size_bytes(),
			path: entry.path,
			directory: entry.directory,
			last_modified_ms: entry.modified_ms,
			mime_type: entry.mime_type,
		});
	}
	Ok(listing)
}

/// Runs a requested local operation through the selected disk and projects its result to JSON.
async fn execute(storage: &AttachmentStorage, request: Request) -> DemoResult<Value> {
	let disk = storage.storage.disk(&request.disk).await?;
	let path = request.path.as_str();
	// Check the disk capability before reading or changing an object.
	let local_path = match disk.local_path(path) {
		Ok(path) => Some(path),
		Err(StorageError::InvalidPath) if path.is_empty() && request.operation == "list" => None,
		Err(error) => return Err(error.into()),
	};
	match request.operation.as_str() {
		"list" => Ok(serde_json::to_value(list_files(disk.as_ref(), path, request.deep, None).await?.entries)?),
		"stat" => {
			let info = disk.stat(path).await?;
			let last_modified =
				chrono::DateTime::from_timestamp_millis(i64::try_from(info.modified_ms)?)
					.ok_or("invalid file modification time")?;
			Ok(json!({
				"size": info.size, "contentType": info.mime_type,
				"lastModified": last_modified.to_rfc3339(),
				"localPath": local_path, "url": disk.url(path).unwrap_or_default(),
			}))
		}
		"exists" => Ok(json!(disk.exists(path).await?)),
		"read" => {
			let limit = request.max_bytes.ok_or("maxBytes is required for a buffered storage read")?;
			Ok(json!(disk.read_to_string(path, limit).await?))
		}
		"copy" => {
			let limit = parse_attachment_limit(&raw_attachment_limit()?)?.max(32 * 1024 * 1024) as u64;
			disk.copy(path, &request.to, limit).await?;
			Ok(Value::Null)
		}
		"move" => {
			disk.move_file(path, &request.to).await?;
			Ok(Value::Null)
		}
		"delete" => Ok(json!(disk.delete(path).await?)),
		operation => Err(format!("unknown Notes storage operation {operation:?}").into()),
	}
}
