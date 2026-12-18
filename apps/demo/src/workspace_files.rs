//! Private, versioned workspace files over the framework media service.

use super::{
	DemoResult, DemoServices,
	note_routes::valid_id,
	provider_routes::{error, response},
	workspaces::workspace_owned,
};
use db3_app::{
	App,
	ai::{AGENT_FILE_CHARACTERS, agent_file_target},
	apps::RuntimeSession,
	http::{
		Method, Request, Response, Router, StreamingRequest, StreamingResponse, path_parameters,
		record_http_error,
	},
	media::{MediaError, RevisionOptions, VersionedItem},
	storage::StorageError,
	views::{ViewRef, view_link},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, io::Cursor, sync::Arc};

const COLLECTION: &str = "/api/note-workspaces/:organization/files";
const MEMBER: &str = "/api/note-workspaces/:organization/files/:item";
const REVISIONS: &str = "/api/note-workspaces/:organization/files/:item/versions";
pub(super) const SCOPE: &str = "notes.workspace";
pub(super) const KEY: &str = "agent-files";
const BODY_LIMIT: usize = 6_010_000;

/// An explicit replacement of a text file at its workspace path.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileWrite {
	path: String,
	content: String,
}

/// Text for a new revision of an already-authorized file.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileRevision {
	content: String,
}

/// Mounts authenticated workspace file operations with bounded writes and streamed downloads.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	runtime: Arc<RuntimeSession>,
	origin: &str,
) -> DemoResult {
	for path in [COLLECTION, REVISIONS] {
		let services = Arc::clone(&services);
		let runtime = Arc::clone(&runtime);
		let origin = origin.to_owned();
		router.route_with_body_limit(Method::Post, path, BODY_LIMIT, move |request, host| {
			let services = Arc::clone(&services);
			let runtime = Arc::clone(&runtime);
			let origin = origin.clone();
			async move {
				let Ok(_permit) = runtime.enter() else {
					return Ok(error(503, "Application is unavailable."));
				};
				Ok(write_workspace_file(&services, &host, &request, &origin)
					.await
					.unwrap_or_else(|refusal| refusal))
			}
		})?;
	}
	for (method, path) in [
		(Method::Get, COLLECTION),
		(Method::Get, MEMBER),
		(Method::Delete, MEMBER),
	] {
		let services = Arc::clone(&services);
		let runtime = Arc::clone(&runtime);
		let origin = origin.to_owned();
		let handle = move |request: StreamingRequest, host: Arc<App>| {
			let services = Arc::clone(&services);
			let runtime = Arc::clone(&runtime);
			let origin = origin.clone();
			async move {
				let Ok(_permit) = runtime.enter() else {
					return Ok(StreamingResponse::buffered(error(
						503,
						"Application is unavailable.",
					)));
				};
				Ok(workspace_file(&services, &host, &request.metadata, &origin)
					.await
					.unwrap_or_else(StreamingResponse::buffered))
			}
		};
		router.stream_route(method, path, handle)?;
	}
	Ok(())
}

/// Saves parsed input to an authorized workspace after the router has checked the body.
async fn write_workspace_file(
	services: &DemoServices,
	host: &App,
	request: &Request,
	origin: &str,
) -> Result<Response, Response> {
	let (workspace, item) = authorize(services, host, request, origin).await?;
	let Some(id) = item else {
		return save(services, host, &workspace, &request.body).await;
	};
	let library = services
		.media
		.find_library(SCOPE, &workspace, KEY)
		.await
		.map_err(|failure| media_error(host, failure))?
		.ok_or_else(missing_file)?;
	revise(services, host, &library, &id, &request.body).await
}

/// Resolves an authorized library before accessing its metadata or streaming a file.
async fn workspace_file(
	services: &DemoServices,
	host: &App,
	request: &Request,
	origin: &str,
) -> Result<StreamingResponse, Response> {
	let (workspace, item) = authorize(services, host, request, origin).await?;
	let library = services
		.media
		.find_library(SCOPE, &workspace, KEY)
		.await
		.map_err(|failure| media_error(host, failure))?;
	let Some(id) = item.as_deref() else {
		let files = match library {
			None => Vec::new(),
			Some(library) => services
				.media
				.list_versioned_items(&library, 200)
				.await
				.map_err(|failure| media_error(host, failure))?
				.into_iter()
				.map(project)
				.collect(),
		};
		return Ok(StreamingResponse::buffered(response(
			200,
			json!({"files":files}),
		)));
	};
	let library = library.ok_or_else(missing_file)?;
	if request.method == Method::Delete {
		services
			.media
			.delete_versioned_item(&library, id)
			.await
			.map_err(|failure| media_error(host, failure))?;
		return Ok(StreamingResponse::buffered(Response {
			status: 204,
			headers: BTreeMap::new(),
			body: Vec::new(),
		}));
	}
	let version = revision_query(request)?;
	let item = services
		.media
		.find_item_version(&library, id, version.as_deref())
		.await
		.map_err(|failure| media_error(host, failure))?;
	let bytes = services
		.media
		.read_file(&library, &item.file.id)
		.await
		.map_err(|failure| media_error(host, failure))?;
	Ok(StreamingResponse::from_reader(
		200,
		BTreeMap::from([
			("content-type".into(), "application/octet-stream".into()),
			("content-length".into(), item.file.size.to_string()),
			("content-disposition".into(), "attachment".into()),
			("cache-control".into(), "private, no-store".into()),
			("x-content-type-options".into(), "nosniff".into()),
		]),
		bytes,
	))
}

/// Commits a new text revision by the existing item ID within the authorized library.
async fn revise(
	services: &DemoServices,
	host: &App,
	library: &db3_app::media::MediaLibrary,
	id: &str,
	bytes: &[u8],
) -> Result<Response, Response> {
	let input: FileRevision = serde_json::from_slice(bytes).map_err(|_| invalid_revision())?;
	if input.content.encode_utf16().count() > AGENT_FILE_CHARACTERS {
		return Err(invalid_revision());
	}
	let current = services
		.media
		.find_item_version(library, id, None)
		.await
		.map_err(|failure| media_error(host, failure))?;
	if !agent_file_target(&current.path)
		.is_some_and(|(_, mime_type)| mime_type == current.file.mime_type)
	{
		return Err(error(415, "This file cannot be edited as text."));
	}
	let item = services
		.media
		.store_version(
			library,
			id,
			Box::pin(Cursor::new(input.content.into_bytes())),
			(AGENT_FILE_CHARACTERS * 3) as u64,
			RevisionOptions {
				disk: Some(&services.notes_disk),
				..RevisionOptions::default()
			},
		)
		.await
		.map_err(|failure| media_error(host, failure))?;
	Ok(response(201, json!({"file":project(item)})))
}

/// Reports malformed or oversized text in an item edit.
fn invalid_revision() -> Response {
	error(400, "Supply bounded text content.")
}

/// Resolves the owned workspace and validates any item ID before media operations.
async fn authorize(
	services: &DemoServices,
	host: &App,
	request: &Request,
	origin: &str,
) -> Result<(String, Option<String>), Response> {
	if request.method != Method::Get
		&& request.headers.get("origin").map(String::as_str) != Some(origin)
	{
		return Err(error(403, "Request origin is not allowed."));
	}
	let actor = services
		.viewer(request)
		.await
		.map_err(|_| unavailable())?
		.ok_or_else(|| error(401, "Please sign in."))?;
	let parameters = path_parameters(host).ok_or_else(unavailable)?;
	let workspace = parameters.get("organization")
		.filter(|id| valid_id(id))
		.ok_or_else(|| error(404, "Workspace not found."))?;
	if !workspace_owned(&services.database, workspace, &actor.id)
		.await
		.map_err(|_| unavailable())?
	{
		return Err(error(404, "Workspace not found."));
	}
	let item = parameters.get("item");
	if item.is_some_and(|id| !valid_id(id)) {
		return Err(invalid_reference());
	}
	Ok((workspace.clone(), item.cloned()))
}

/// Rejects invalid, duplicate or empty revision selectors before resolving the media item.
fn revision_query(request: &Request) -> Result<Option<String>, Response> {
	let mut revision = None;
	for (key, candidate) in
		url::form_urlencoded::parse(request.query.as_deref().unwrap_or("").as_bytes())
	{
		if key == "version" {
			if revision.is_some() || !valid_id(&candidate) {
				return Err(invalid_reference());
			}
			revision = Some(candidate.into_owned());
		}
	}
	Ok(revision)
}

/// Replaces bounded text and returns the stable file link and newly committed revision.
async fn save(
	services: &DemoServices,
	host: &App,
	workspace: &str,
	bytes: &[u8],
) -> Result<Response, Response> {
	let input: FileWrite = serde_json::from_slice(bytes).map_err(|_| invalid_write())?;
	let (path, mime_type) = agent_file_target(&input.path).ok_or_else(invalid_write)?;
	if input.content.encode_utf16().count() > AGENT_FILE_CHARACTERS {
		return Err(invalid_write());
	}
	let library = services
		.media
		.library_for(SCOPE, workspace, KEY, "Workspace files")
		.await
		.map_err(|failure| media_error(host, failure))?;
	let (item, created) = services
		.media
		.store_item_version(
			&library,
			&path,
			mime_type,
			Box::pin(Cursor::new(input.content.into_bytes())),
			(AGENT_FILE_CHARACTERS * 3) as u64,
			Some(&services.notes_disk),
		)
		.await
		.map_err(|failure| media_error(host, failure))?;
	Ok(response(
		if created { 201 } else { 200 },
		json!({"file":project(item),"created":created}),
	))
}

/// Projects only public file metadata and the opaque view link.
fn project(item: VersionedItem) -> Value {
	let link = view_link(ViewRef {
		kind: "file",
		id: &item.id,
		version: None,
	});
	let updated_at = chrono::DateTime::from_timestamp_millis(item.changed_at)
		.map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
	let mut output = json!({
		"id":item.id,"path":item.path,"link":link,"version":item.file.id,
		"type":item.file.mime_type,"size":item.file.size,"updatedAt":updated_at,
	});
	if let Some((conversation, run)) = item.file.meta["conversation"]
		.as_str()
		.zip(item.file.meta["run"].as_str())
	{
		output["writtenBy"] = json!({"conversation":conversation,"run":run});
	}
	output
}

/// Maps deliberate client errors and records unexpected media failures privately.
fn media_error(host: &App, failure: MediaError) -> Response {
	match failure {
		MediaError::Missing | MediaError::Scope | MediaError::Storage(StorageError::Missing) => {
			missing_file()
		}
		MediaError::PathConflict | MediaError::LegacyPathConflict => {
			error(409, "The media path conflicts with the workspace tree.")
		}
		failure => {
			record_http_error(host, failure);
			unavailable()
		}
	}
}

/// Reports a missing item or revision without leaking foreign storage metadata.
fn missing_file() -> Response {
	error(404, "File not found.")
}

/// Reports an invalid item or revision identifier.
fn invalid_reference() -> Response {
	error(400, "Invalid file reference.")
}

/// Reports a rejected file write without logging or reflecting the submitted text.
fn invalid_write() -> Response {
	error(400, "Supply a supported path and bounded text content.")
}

/// Keeps storage and SQL errors out of public responses.
fn unavailable() -> Response {
	error(500, "The request could not be completed.")
}
