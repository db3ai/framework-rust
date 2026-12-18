//! Private Notes disk uploads using the app's configured storage providers.

use std::{collections::BTreeMap, sync::Arc};

use db3_app::{
	apps::{
		is_resumable_route_upload, read_route_request, serve_resumable_stream_route_upload,
		serve_stream_route_upload, ActionDefinition, AppError, RouteArguments, RouteContract,
		RouteFailure, RouteResult, RouteRisk, RouteUpload, StreamUpload,
	},
	http::{Method, StreamingRequest, StreamingResponse},
	media::UploadKind,
	storage::{normalize_path, ConfiguredStorage, PutOptions, Reader, StorageDisk, StorageError},
	App,
};
use serde_json::{json, Value};

use super::{
	provider_routes::error, workspace_api::workspace_route_caller, workspaces, DemoServices,
};

const FILE_PATH: &str = "/workspaces/:organization/storage/file";
const IMPORT_PATH: &str = "/workspaces/:organization/storage/import";

/// Lists the private file and import actions for the installed feature and route reference.
pub(super) fn contracts() -> Result<Vec<RouteContract>, AppError> {
	Ok(vec![
		contract(Method::Post, FILE_PATH)?,
		contract(Method::Get, FILE_PATH)?,
		contract(Method::Post, IMPORT_PATH)?,
	])
}

/// Shares the same path and disk input fields across app-owned upload routes.
fn contract(method: Method, path: &str) -> Result<RouteContract, AppError> {
	let mut route = super::workspace_upload::contract()?;
	route.path = path.into();
	route.method = method;
	route.input.query = Some(json!({
		"type": "object", "properties": {"disk": {"type": "string"}, "path": {"type": "string"}}
	}));
	if method == Method::Get {
		route.input = route.input.with_secret_input(false);
		route.summary = Some("Read a file from the workspace disk.".into());
		route.risk = Some(RouteRisk::Private);
		route.status = Some(200);
		route.upload = None;
		route.download = true;
	} else if path == IMPORT_PATH {
		route.summary = Some("Import a text or PDF file to the workspace disk.".into());
		route.upload = Some(
			RouteUpload::stream(64 * 1024, vec![UploadKind::Text, UploadKind::Pdf])?
				.with_type_limits([(UploadKind::Pdf, 128 * 1024)])?,
		);
	} else {
		route.summary = Some("Write a file to the workspace disk.".into());
		route.upload = Some(RouteUpload::stream(
			super::workspace_upload::UPLOAD_BYTES,
			Vec::new(),
		)?);
	}
	Ok(route)
}

/// Mounts the app-owned read, raw write and resumable requests under the same workspace feature gate.
pub(super) fn actions() -> Result<Vec<ActionDefinition>, AppError> {
	let mut actions = Vec::new();
	for route in contracts()? {
		actions.push(action(route.clone(), route.clone(), None)?);
		if route.upload.is_some() {
			actions.extend(continuations(&route)?);
		}
	}
	Ok(actions)
}

/// Keeps the upload admission and policy on the follow-up requests for an app-owned file.
fn continuations(write: &RouteContract) -> Result<Vec<ActionDefinition>, AppError> {
	let mut actions = Vec::new();
	for (method, summary) in [
		(Method::Head, "Read the offset of a workspace disk upload."),
		(Method::Patch, "Continue a workspace disk upload."),
		(Method::Delete, "Cancel a workspace disk upload."),
	] {
		let mut route = write.clone();
		route.path.push_str("/:upload");
		route.method = method;
		route.summary = Some(summary.into());
		route.risk = Some(if method == Method::Head {
			RouteRisk::Private
		} else {
			RouteRisk::Change
		});
		route.upload = None;
		actions.push(action(
			route,
			write.clone(),
			Some(super::workspace_upload::UPLOAD_BYTES as usize + 64 * 1024),
		)?.upload_continuation()?);
	}
	Ok(actions)
}

/// Runs each HTTP action through the same admitted application code.
fn action(
	route: RouteContract,
	upload: RouteContract,
	body_limit: Option<usize>,
) -> Result<ActionDefinition, AppError> {
	ActionDefinition::described_stream(route, body_limit, move |request, host| {
		let upload = upload.clone();
		async move { Ok(disk_file(request, &host, &upload).await) }
	})
}

/// Authenticates the session and rechecks ownership before accessing the configured disk.
async fn disk_file(
	request: StreamingRequest,
	host: &App,
	route: &RouteContract,
) -> StreamingResponse {
	let Some(services) = host.provided::<DemoServices>() else {
		return StreamingResponse::buffered(error(503, "Application is unavailable."));
	};
	let Some(storage) = host.provided::<ConfiguredStorage>() else {
		return StreamingResponse::buffered(error(503, "Storage is unavailable."));
	};
	let result = serve_disk_file(request, host, &services, &storage, route).await;
	result
		.unwrap_or_else(|failure| StreamingResponse::buffered(workspaces::workspace_error(failure)))
}

/// Shares the app-owned disk writer between raw requests and completed resumable sessions.
async fn serve_disk_file(
	request: StreamingRequest,
	host: &App,
	services: &DemoServices,
	storage: &ConfiguredStorage,
	route: &RouteContract,
) -> RouteResult<StreamingResponse> {
	let mut caller = workspace_route_caller(services, &request.metadata, host).await?;
	let id = caller.params.remove("upload");
	workspaces::require_workspace(
		&services.database,
		caller.params.get("organization").map(String::as_str),
		&caller.actor.id,
	)
	.await?;
	if route.download {
		let arguments = route
			.input
			.parse(read_route_request(&request.metadata, caller, false)?)?;
		return read_disk_file(storage, arguments).await;
	}
	let stream = StreamUpload {
		accept: |args, name| accept_disk_file(storage, args, name),
		write: |args, name, reader| write_disk_file(storage, args, name, reader),
	};
	let response = if is_resumable_route_upload(&request.metadata) {
		serve_resumable_stream_route_upload(
			request,
			route,
			caller,
			&services.notes_uploads,
			id.as_deref(),
			stream,
		)
		.await?
	} else if request.metadata.method == Method::Post {
		serve_stream_route_upload(request, route, caller, stream).await?
	} else {
		return Err(RouteFailure::new(404, "That upload is unavailable.").into());
	};
	Ok(StreamingResponse::buffered(response))
}

/// Checks the current workspace's disk and destination before its upload begins.
async fn accept_disk_file(
	storage: &ConfiguredStorage,
	args: RouteArguments,
	name: String,
) -> RouteResult<()> {
	disk_target(storage, &args, &name).await?;
	Ok(())
}

/// Publishes a complete stream using the app's configured storage provider.
async fn write_disk_file(
	storage: &ConfiguredStorage,
	args: RouteArguments,
	name: String,
	reader: Reader,
) -> RouteResult<Value> {
	let target = disk_target(storage, &args, &name).await?;
	target
		.disk
		.write_stream(
			&target.key,
			reader,
			super::workspace_upload::UPLOAD_BYTES,
			PutOptions::default(),
		)
		.await?;
	Ok(json!({ "disk": target.disk.name(), "path": target.path }))
}

/// Streams an authenticated disk read without including the provider's storage address in the reply.
async fn read_disk_file(
	storage: &ConfiguredStorage,
	args: RouteArguments,
) -> RouteResult<StreamingResponse> {
	let target = disk_target(storage, &args, "").await?;
	let reader = match target.disk.read_stream(&target.key).await {
		Ok(reader) => reader,
		Err(StorageError::Missing) => {
			return Err(RouteFailure::new(404, "That file is unavailable.").into())
		}
		Err(error) => return Err(error.into()),
	};
	let headers = BTreeMap::from([
		("content-type".into(), "application/octet-stream".into()),
		("cache-control".into(), "private, no-store".into()),
	]);
	Ok(StreamingResponse::from_reader(200, headers, reader))
}

/// A resolved disk and caller-visible path beneath the current workspace.
struct DiskFile {
	disk: Arc<dyn StorageDisk>,
	key: String,
	path: String,
}

/// Resolves portable, slash-separated paths within the admitted workspace prefix.
async fn disk_target(
	storage: &ConfiguredStorage,
	args: &RouteArguments,
	filename: &str,
) -> RouteResult<DiskFile> {
	let missing = || RouteFailure::new(404, "That storage disk is unavailable.");
	let query = args.query.as_ref();
	let disk_name = match query.and_then(|query| query.get("disk")) {
		Some(value) => value
			.as_str()
			.filter(|name| !name.is_empty())
			.ok_or_else(missing)?,
		None => storage.default_name(),
	};
	let disk = match storage.disk(disk_name).await {
		Ok(disk) => disk,
		Err(StorageError::UnknownDisk) => return Err(missing().into()),
		Err(error) => return Err(error.into()),
	};
	let requested = match query.and_then(|query| query.get("path")) {
		Some(value) => value
			.as_str()
			.ok_or_else(|| RouteFailure::new(400, "That path is not valid."))?,
		None => filename,
	};
	let path = disk_path(requested)?;
	let key = format!(
		"workspace-disk/{}{path}",
		args.caller.params["organization"]
	);
	Ok(DiskFile { disk, key, path })
}

/// Checks a file path before it is combined with the workspace-owned storage prefix.
fn disk_path(requested: &str) -> Result<String, RouteFailure> {
	let invalid = || RouteFailure::new(400, "That path is not valid.");
	if requested.encode_utf16().count() > 1024 || requested.contains(['\0', '\\']) {
		return Err(invalid());
	}
	let parts: Vec<_> = requested
		.split('/')
		.filter(|part| !part.is_empty())
		.collect();
	if parts.is_empty() {
		return Err(RouteFailure::new(400, "Choose a file or folder."));
	}
	if parts
		.iter()
		.any(|part| matches!(*part, "." | "..") || part.encode_utf16().count() > 255)
	{
		return Err(invalid());
	}
	let key = normalize_path(&parts.join("/"), false).map_err(|_| invalid())?;
	Ok(format!("/{key}"))
}
