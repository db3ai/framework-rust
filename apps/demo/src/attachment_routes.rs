//! Notes attachments and explicit public raster delivery over the managed media service.

use super::{
	DemoResult, DemoServices, note_routes,
	provider_routes::{error, response},
};
use db3_app::App;
use db3_app::ai::{ModelImage, is_model_document_type, matches_document_signature};
use db3_app::db::Database;
use db3_app::http::{
	Method, Request, Response, Router, StreamError, StreamingRequest, StreamingResponse,
	path_parameters,
};
use db3_app::media::{MediaError, MediaFile, MediaItem, MediaLibrary, ReconstructedImageOptions, is_reconstructible_image};
use db3_app::storage::{Reader, StorageError, Visibility};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;
use tokio::io::AsyncReadExt;

const COLLECTION: &str = "/api/notes/:id/attachments";
const CANONICAL: &str = "/api/notes/:id/attachments/image";
const MEMBER: &str = "/api/notes/:id/attachments/:fileId";
const PREVIEW: &str = "/api/notes/:id/attachments/:fileId/image";
const PUBLIC_IMAGES: &str = "/api/notes/:id/public-images";
const PUBLIC_IMAGE: &str = "/api/notes/:id/public-images/:fileId";
const REVIEW: &str = "/api/notes/:id/attachments/:fileId/security-review";
const TREE: &str = "/api/notes/:id/attachment-tree";
const PLACEMENT: &str = "/api/notes/:id/attachments/:fileId/placements";
pub(super) const SCOPE: &str = "notes.note";
pub(super) const KEY: &str = "attachments";
const MIME: &str = "application/octet-stream";
const DEFAULT_MAX_BYTES: usize = 1 << 20;
const CANONICAL_MAX_BYTES: usize = 32 * 1024 * 1024;

const INVALID_BYTE_LIMIT: &str = "DB3_NOTES_ATTACHMENT_MAX_BYTES must be an integer from 1 to 67108864.";

/// Captures the raw Notes attachment setting from the process environment.
pub(super) fn raw_attachment_limit() -> DemoResult<String> {
	match std::env::var("DB3_NOTES_ATTACHMENT_MAX_BYTES") {
		Ok(value) => Ok(value),
		Err(std::env::VarError::NotPresent) => Ok(String::new()),
		Err(std::env::VarError::NotUnicode(_)) => Err(INVALID_BYTE_LIMIT.into()),
	}
}

/// Applies the Notes attachment range to the setting captured at boot.
pub(super) fn parse_attachment_limit(value: &str) -> DemoResult<usize> {
	let value = value.trim();
	if value.is_empty() {
		return Ok(DEFAULT_MAX_BYTES);
	}
	value
		.parse::<usize>()
		.ok()
		.filter(|size| value.bytes().all(|byte| byte.is_ascii_digit()) && (1..=64 * 1024 * 1024).contains(size))
		.ok_or_else(|| INVALID_BYTE_LIMIT.into())
}

/// Mounts buffered metadata actions and streaming binary actions at the same owned resource.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str, max_bytes: usize) -> DemoResult {
	mount_review(router, Arc::clone(&services), origin)?;
	mount_tree(router, Arc::clone(&services), origin)?;
	mount_public_images(router, Arc::clone(&services))?;
	for (method, path) in [(Method::Get, COLLECTION), (Method::Delete, MEMBER)] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		router.route(method, path, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				let (note, _) = match authorize(&services, &host, &request, &origin).await {
					Ok(note) => note,
					Err(reply) => return Ok(reply),
				};
				if request.method == Method::Get {
					return Ok(list(&services, &note).await);
				}
				let (library, id) = match member(&services, &host, &note).await {
					Ok(file) => file,
					Err(reply) => return Ok(reply),
				};
				Ok(match services.media.delete_file(&library, &id).await {
					Ok(()) => Response {
						status: 204,
						headers: BTreeMap::new(),
						body: Vec::new(),
					},
					Err(failure) => media_error(failure),
				})
			}
		})?;
	}
	for (method, path) in [
		(Method::Post, COLLECTION),
		(Method::Post, CANONICAL),
		(Method::Post, PUBLIC_IMAGES),
		(Method::Get, MEMBER),
		(Method::Get, PREVIEW),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		let canonical = match path {
			CANONICAL => Some(Visibility::Private),
			PUBLIC_IMAGES => Some(Visibility::Public),
			_ => None,
		};
		let body_limit = if canonical.is_some() { max_bytes.min(CANONICAL_MAX_BYTES) } else { max_bytes };
		// Uploads carry an app-owned limit. Downloads keep the ordinary stream route policy.
		let handle = move |request: StreamingRequest, host: Arc<App>| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				let (note, owner) = match authorize(&services, &host, &request.metadata, &origin).await {
					Ok(note) => note,
					Err(reply) => return Ok(StreamingResponse::buffered(reply)),
				};
				if request.metadata.method == Method::Post {
					return Ok(StreamingResponse::buffered(
						upload(&services, &note, &owner, request, body_limit as u64, canonical).await,
					));
				}
				let (library, id) = match member(&services, &host, &note).await {
					Ok(file) => file,
					Err(reply) => return Ok(StreamingResponse::buffered(reply)),
				};
				let response = if path == PREVIEW {
					preview(&services, &library, &id, request.metadata.query.as_deref()).await
				} else {
					download(&services, &library, &id).await
				};
				Ok(response
					.unwrap_or_else(StreamingResponse::buffered))
			}
		};
		if method == Method::Post {
			router.stream_route_with_body_limit(method, path, body_limit, handle)?;
		} else {
			router.stream_route(method, path, handle)?;
		}
	}
	Ok(())
}

/// Mounts public delivery through the note adoption and file visibility checks.
fn mount_public_images(router: &mut Router, services: Arc<DemoServices>) -> DemoResult {
	router.stream_route(Method::Get, PUBLIC_IMAGE, move |_request, host| {
		let services = Arc::clone(&services);
		async move {
			Ok(public_image(&services, &host).await.unwrap_or_else(StreamingResponse::buffered))
		}
	})?;
	Ok(())
}

/// Opens an explicitly public raster in the adopted note library and streams it without caching.
async fn public_image(services: &DemoServices, host: &App) -> Result<StreamingResponse, Response> {
	let parameters = path_parameters(host).ok_or_else(failed)?;
	let note = parameters
		.get("id")
		.filter(|id| note_routes::valid_id(id))
		.ok_or_else(|| error(400, "Check the supplied fields and their length limits."))?;
	let (library, id) = member(services, host, note).await?;
	let file = services.media.file(&library, &id).await.map_err(media_error)?;
	if file.visibility != Visibility::Public || !is_reconstructible_image(&file.mime_type) {
		return Err(error(404, "Attachment not found."));
	}
	let reader = services.media.read_file(&library, &id).await.map_err(media_error)?;
	Ok(StreamingResponse::from_reader(
		200,
		BTreeMap::from([
			("content-type".into(), file.mime_type),
			("content-length".into(), file.size.to_string()),
			("cache-control".into(), "no-store".into()),
			("x-content-type-options".into(), "nosniff".into()),
		]),
		reader,
	))
}

/// Mounts private browser metadata routes alongside the binary attachment routes.
fn mount_tree(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path) in [(Method::Get, TREE), (Method::Post, PLACEMENT)] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		let limit = if method == Method::Post { 16_384 } else { crate::NOTES_BODY_LIMIT };
		router.route_with_body_limit(method, path, limit, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				let (note, _) = match authorize(&services, &host, &request, &origin).await {
					Ok(note) => note,
					Err(reply) => return Ok(reply),
				};
				if request.method == Method::Get {
					return Ok(tree(&services, &note).await);
				}
				let (library, id) = match member(&services, &host, &note).await {
					Ok(file) => file,
					Err(reply) => return Ok(reply),
				};
				Ok(place(&services, &library, &id, &request.body).await)
			}
		})?;
	}
	Ok(())
}

/// Lists folder metadata and placements of files adopted by this exact note.
async fn tree(services: &DemoServices, note: &str) -> Response {
	let library = match services.media.find_library(SCOPE, note, KEY).await {
		Ok(Some(library)) => library,
		Ok(None) => return response(200, json!({"items": []})),
		Err(failure) => return media_error(failure),
	};
	let adopted = sqlx::query_scalar::<_, String>(
		"SELECT file_id FROM demo_note_attachments WHERE note_id=?",
	)
	.bind(note)
	.fetch_all(services.database.executor())
	.await;
	let Ok(adopted) = adopted else {
		return failed();
	};
	let adopted: HashSet<_> = adopted.into_iter().collect();
	match services.media.items(&library).await {
		Ok(items) => response(
			200,
			json!({"items": items.iter().filter(|item| {
			item.file_id.as_ref().is_none_or(|id| adopted.contains(id))
		}).map(project_placement).collect::<Vec<_>>() }),
		),
		Err(failure) => media_error(failure),
	}
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AttachmentPlacement {
	folder_path: Option<String>,
	name: Option<String>,
	meta: Option<Value>,
}

/// Places one already-authorized file under a validated browser folder.
async fn place(services: &DemoServices, library: &MediaLibrary, id: &str, body: &[u8]) -> Response {
	if body.len() > 16_384 {
		return error(413, "Attachment placement exceeds the request limit.");
	}
	let Ok(input) = serde_json::from_slice::<AttachmentPlacement>(body) else {
		return error(400, "Invalid attachment placement.");
	};
	match services
		.media
		.attach_file_with_meta(
			library,
			id,
			input.folder_path.as_deref().unwrap_or("/"),
			input.name.as_deref(),
			input.meta.unwrap_or(Value::Null),
		)
		.await
	{
		Ok(item) => response(201, json!({"item": project_placement(&item)})),
		Err(MediaError::Invalid | MediaError::PathConflict) => error(400, "Invalid attachment placement."),
		Err(failure) => media_error(failure),
	}
}

/// Projects the common browser tree shape without exposing the storage binding.
fn project_placement(item: &MediaItem) -> Value {
	json!({"id":item.id, "rootId":item.root_id, "parentId":item.parent_id, "fileId":item.file_id,
		"type": if item.kind == "directory" { "dir" } else { item.kind.as_str() },
		"name":item.name, "path":item.path, "meta":item.meta})
}

/// Opens a private raster preview using the note-scoped derivative cache.
async fn preview(
	services: &DemoServices,
	library: &MediaLibrary,
	id: &str,
	query: Option<&str>,
) -> Result<StreamingResponse, Response> {
	let width = db3_app::media::image_variant_width(query)
		.map_err(|_| error(400, "Image width must be an integer between 1 and 4096."))?;
	let file = services.media.file(library, id).await.map_err(media_error)?;
	if !is_reconstructible_image(&file.mime_type) {
		return Err(error(422, "Attachment cannot be previewed as an image."));
	}
	let image = services.media.open_image_variant(library, id, width).await.map_err(|failure| match failure {
		MediaError::Missing | MediaError::Scope | MediaError::Storage(StorageError::Missing) => media_error(failure),
		MediaError::Busy | MediaError::Timeout => error(503, "Image preview is temporarily unavailable."),
		_ => error(502, "Attachment image preview could not be generated."),
	})?;
	Ok(StreamingResponse::from_reader(200, BTreeMap::from([
		("content-type".into(), image.mime_type),
		("cache-control".into(), "private, no-store".into()),
		("x-content-type-options".into(), "nosniff".into()),
	]), image.reader))
}

/// Resolves a note only after origin and session verification and before the stream is consumed.
pub(super) async fn authorize(
	services: &DemoServices,
	host: &App,
	request: &Request,
	origin: &str,
) -> Result<(String, String), Response> {
	if request.method != Method::Get
		&& request.headers.get("origin").map(String::as_str) != Some(origin)
	{
		return Err(error(403, "Request origin is not allowed."));
	}
	let user = services
		.viewer(request)
		.await
		.map_err(|_| failed())?
		.ok_or_else(|| error(401, "Please sign in."))?;
	let parameters = path_parameters(host).ok_or_else(failed)?;
	let id = parameters
		.get("id")
		.filter(|id| note_routes::valid_id(id))
		.ok_or_else(|| error(400, "Check the supplied fields and their length limits."))?;
	note_routes::find(services, &user.id, id)
		.await
		.map_err(|_| failed())?
		.ok_or_else(|| error(404, "Note not found."))?;
	Ok((id.clone(), user.id))
}

/// Lists one bounded page of adopted ready files in the note's private library.
async fn list(services: &DemoServices, note: &str) -> Response {
	let rows: Result<Vec<(String, String, String, u64)>, _> = sqlx::query_as(
		"SELECT f.id,f.name,f.mime_type,f.size FROM demo_note_attachments a
		JOIN db3_media_files f ON f.id=a.file_id JOIN db3_media_libraries l ON l.id=f.library_id
		WHERE a.note_id=? AND l.scope_type=? AND l.scope_id=? AND l.library_key=? AND f.status='ready'
		ORDER BY f.id DESC LIMIT 100",
	)
	.bind(note)
	.bind(SCOPE)
	.bind(note)
	.bind(KEY)
	.fetch_all(services.database.executor())
	.await;
	match rows {
		Ok(rows) => response(
			200,
			json!({"attachments": rows.into_iter().map(|(id, name, mime, size)|
			json!({"id":id, "name":name, "size":size, "mimeType":mime})).collect::<Vec<_>>() }),
		),
		Err(_) => failed(),
	}
}

/// Streams authorized bytes and keeps Note adoption behind a database deletion guard.
async fn upload(services: &DemoServices, note: &str, owner: &str, request: StreamingRequest, max_bytes: u64, visibility: Option<Visibility>) -> Response {
	let (request, mut reader) = request.into_reader();
	let mime = request.headers.get("content-type").map(String::as_str).unwrap_or_default();
	let canonical = visibility.is_some();
	if canonical && !is_reconstructible_image(mime) {
		return error(415, "Use a supported raster image type.");
	}
	if !canonical && mime != MIME && !super::note_files::supported_image(mime) && !is_model_document_type(mime) {
		return error(415, "Use application/octet-stream or a supported image or document type.");
	}
	let Some(name) = request
		.headers
		.get("x-filename")
		.filter(|name| valid_name(name))
	else {
		return error(400, "Supply a valid attachment filename.");
	};
	if request
		.headers
		.get("content-length")
		.and_then(|value| value.parse::<u64>().ok())
		.is_some_and(|size| size > max_bytes)
	{
		return error(413, "Attachment exceeds the upload limit.");
	}
	let mut prefix = Vec::new();
	let size = if canonical || mime == MIME { 1 } else { 12 };
	match (&mut reader).take(size).read_to_end(&mut prefix).await {
		Ok(_) => {}
		Err(failure) if stream_limit(&failure) => {
			return error(413, "Attachment exceeds the upload limit.");
		}
		Err(_) => return error(400, "Supply a nonempty attachment."),
	}
	if prefix.is_empty() {
		return error(400, "Supply a nonempty attachment.");
	}
	if !canonical && mime != MIME && !ModelImage::matches_signature(mime, &prefix) && !matches_document_signature(mime, &prefix) {
		return error(400, "Attachment bytes do not match the declared file type.");
	}
	let body = Box::pin(Cursor::new(prefix).chain(reader));
	let stored = if let Some(visibility) = visibility {
		let required_owner = (visibility == Visibility::Public).then_some(owner);
		store_canonical_attachment(services, note, name, mime, body, visibility, required_owner).await
	} else {
		store_note_attachment(services, note, name, mime, body, max_bytes, None).await
	};
	match stored {
		Ok(file) => {
			let location = if visibility == Some(Visibility::Public) {
				file["id"].as_str().map(|id| format!("/api/notes/{note}/public-images/{id}"))
			} else {
				None
			};
			let mut reply = response(201, json!({"attachment": file}));
			if let Some(location) = location {
				reply.headers.insert("location".into(), location);
			}
			reply
		}
		Err(reply) => reply,
	}
}

/// Adopts verified bytes through the private Notes library and configured write disk.
pub(super) async fn store_note_attachment(
	services: &DemoServices, note: &str, name: &str, mime: &str, body: Reader, max_bytes: u64, required_owner: Option<&str>,
) -> Result<Value, Response> {
	let library = services
		.media
		.library_for(SCOPE, note, KEY, "Note attachments")
		.await
		.map_err(media_error)?;
	let file = services
		.media
		.store_file_on_disk(&library, name, mime, body, max_bytes, &services.notes_disk)
		.await
		.map_err(media_error)?;
	finish_attachment(services, note, &library, &file, required_owner).await
}

/// Reconstructs all frames before adopting the file with the route's selected disk access.
async fn store_canonical_attachment(
	services: &DemoServices, note: &str, name: &str, mime: &str, body: Reader, visibility: Visibility, required_owner: Option<&str>,
) -> Result<Value, Response> {
	let library = services.media.library_for(SCOPE, note, KEY, "Note attachments").await.map_err(media_error)?;
	let (file, _) = services.media.store_reconstructed_visible_image(&library, name, mime, body, ReconstructedImageOptions {
		disk: Some(&services.notes_disk), visibility, ..Default::default()
	})
		.await.map_err(|failure| match failure {
			MediaError::Image => error(422, "Attachment image could not be reconstructed."),
			MediaError::Busy | MediaError::Timeout => error(503, "Image processing is temporarily unavailable."),
			_ => media_error(failure),
		})?;
	finish_attachment(services, note, &library, &file, required_owner).await
}

/// Adopts a stored file and compensates if its authorized note has since been removed.
async fn finish_attachment(services: &DemoServices, note: &str, library: &MediaLibrary, file: &MediaFile, required_owner: Option<&str>) -> Result<Value, Response> {
	let query = match required_owner {
		Some(owner) => sqlx::query("INSERT INTO demo_note_attachments (file_id,note_id)
			SELECT ?,id FROM demo_notes WHERE id=? AND owner=?").bind(&file.id).bind(note).bind(owner),
		None => sqlx::query("INSERT INTO demo_note_attachments (file_id,note_id) VALUES (?,?)").bind(&file.id).bind(note),
	};
	match query.execute(services.database.executor()).await {
		Ok(result) if result.rows_affected() == 1 => Ok(project(file)),
		Err(failure) if !is_foreign_key(&failure) => Err(failed()),
		_ => {
			services.media.delete_file(library, &file.id).await.map_err(media_error)?;
			Err(error(404, "Note not found."))
		}
	}
}

/// Checks adoption by the authorized note and resolves its existing library.
async fn member(
	services: &DemoServices,
	host: &App,
	note: &str,
) -> Result<(MediaLibrary, String), Response> {
	let parameters = path_parameters(host).ok_or_else(failed)?;
	let id = parameters
		.get("fileId")
		.filter(|id| note_routes::valid_id(id))
		.ok_or_else(|| error(400, "Check the supplied fields and their length limits."))?;
	let library = adopted_library(&services.database, &services.media, note, id).await?;
	Ok((library, id.clone()))
}

/// Resolves an attachment through its exact note adoption and managed media library.
pub(super) async fn adopted_library(
	database: &Database,
	media: &db3_app::media::Media,
	note: &str,
	id: &str,
) -> Result<MediaLibrary, Response> {
	let adopted: Option<String> = sqlx::query_scalar(
		"SELECT file_id FROM demo_note_attachments WHERE note_id=? AND file_id=?",
	)
	.bind(note)
	.bind(id)
	.fetch_optional(database.executor())
	.await
	.map_err(|_| failed())?;
	adopted.ok_or_else(|| error(404, "Attachment not found."))?;
	media
		.find_library(SCOPE, note, KEY)
		.await
		.map_err(media_error)?
		.ok_or_else(|| error(404, "Attachment not found."))
}

/// Streams a private file with an attachment disposition and an exact length.
async fn download(
	services: &DemoServices,
	library: &MediaLibrary,
	id: &str,
) -> Result<StreamingResponse, Response> {
	let file = services
		.media
		.file(library, id)
		.await
		.map_err(media_error)?;
	let reader = services
		.media
		.read_file(library, id)
		.await
		.map_err(media_error)?;
	Ok(StreamingResponse::from_reader(
		200,
		BTreeMap::from([
			("content-type".into(), MIME.into()),
			("content-length".into(), file.size.to_string()),
			(
				"content-disposition".into(),
				format!("attachment; filename=\"{}\"", file.name),
			),
			("cache-control".into(), "private, no-store".into()),
			("x-content-type-options".into(), "nosniff".into()),
		]),
		reader,
	))
}

/// Restricts presentation names to the shared safe basename syntax before receiving bytes.
fn valid_name(name: &str) -> bool {
	let mut bytes = name.bytes();
	name.len() <= 120
		&& !name.ends_with(' ')
		&& bytes
			.next()
			.is_some_and(|byte| byte.is_ascii_alphanumeric())
		&& bytes
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b' '))
}

/// Projects only metadata needed by the attachment client.
fn project(file: &MediaFile) -> Value {
	json!({"id":file.id, "name":file.name, "size":file.size, "mimeType":file.mime_type})
}

/// Recognizes the SQL constraint error emitted by the active driver.
pub(super) fn is_foreign_key(failure: &sqlx::Error) -> bool {
	failure
		.as_database_error()
		.is_some_and(|database| database.is_foreign_key_violation())
}

/// Identifies a transport limit preserved through the AsyncRead adapter.
fn stream_limit(failure: &std::io::Error) -> bool {
	failure
		.get_ref()
		.and_then(|source| source.downcast_ref::<StreamError>())
		== Some(&StreamError::Limit)
}

/// Maps managed media failures without leaking locations or database errors.
pub(super) fn media_error(failure: MediaError) -> Response {
	match failure {
		MediaError::Missing | MediaError::Scope | MediaError::Storage(StorageError::Missing) => {
			error(404, "Attachment not found.")
		}
		MediaError::Storage(StorageError::Limit) => {
			error(413, "Attachment exceeds the upload limit.")
		}
		MediaError::Storage(StorageError::Io(failure)) if stream_limit(&failure) => {
			error(413, "Attachment exceeds the upload limit.")
		}
		_ => failed(),
	}
}

/// Reuses the private attachment checks before giving a report to the security review agent.
fn mount_review(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	let origin = origin.to_owned();
	router.route_with_body_limit(Method::Post, REVIEW, 1_024, move |request, host| {
		let services = Arc::clone(&services);
		let origin = origin.clone();
		async move {
			let (note, user) = match authorize(&services, &host, &request, &origin).await {
				Ok(scope) => scope,
				Err(failure) => return Ok(failure),
			};
			if !request.body.is_empty() {
				return Ok(error(400, "Select a saved report attachment without a request body."));
			}
			let (library, id) = match member(&services, &host, &note).await {
				Ok(file) => file,
				Err(failure) => return Ok(failure),
			};
			Ok(super::security_review::review(&services, &note, &user, &library, &id).await)
		}
	})?;
	Ok(())
}

/// Emits a safe error for operations with private provider or database causes.
fn failed() -> Response {
	error(500, "The request could not be completed.")
}
