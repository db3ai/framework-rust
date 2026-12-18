//! Receives bounded file uploads in the private Notes workspace library.

use db3_app::{
	apps::{
		is_resumable_route_upload, receive_route_upload, serve_resumable_route_upload,
		ActionDefinition, AppError, ResumableRouteUpload, RouteArguments, RouteContract,
		RouteInput, RouteResult, RouteRisk, RouteUpload,
	},
	http::{Method, Response, StreamingRequest, StreamingResponse},
	media::{MediaLibrary, UploadKind, VersionedItem},
	App,
};
use serde_json::{json, Value};

use super::{
	provider_routes::{error, response},
	workspace_api::workspace_route_caller,
	workspace_files::{KEY, SCOPE},
	workspaces, DemoServices,
};

pub(super) const UPLOAD_BYTES: u64 = 1 << 20;

/// Describes the same file policy used by the native streaming action.
pub(super) fn contract() -> Result<RouteContract, AppError> {
	let mut input = RouteInput::default().with_secret_input(true);
	input.params = Some(json!({
		"type":"object", "required":["organization"], "properties":{"organization":{"type":"string"}}
	}));
	Ok(RouteContract {
		app_id: workspaces::PLUGIN.into(),
		method: Method::Post,
		path: "/workspaces/:organization/files".into(),
		summary: Some("Upload a private workspace file.".into()),
		risk: Some(RouteRisk::Change),
		status: Some(201),
		input,
		upload: Some(RouteUpload::new(
			vec![
				UploadKind::Markdown,
				UploadKind::Text,
				UploadKind::Pdf,
				UploadKind::Png,
			],
			UPLOAD_BYTES,
			"/imports",
		)?),
		download: false,
	})
}

/// Adds the upload stream under the installed feature's authorization and lifecycle.
pub(super) fn action() -> Result<ActionDefinition, AppError> {
	let route = contract()?;
	ActionDefinition::described_stream(route.clone(), None, move |request, host| {
		let route = route.clone();
		async move { Ok(upload(request, &host, route).await) }
	})
}

/// Mounts private offset, part and cancellation requests under the same workspace feature gate.
pub(super) fn continuations() -> Result<Vec<ActionDefinition>, AppError> {
	let upload = contract()?;
	[Method::Head, Method::Patch, Method::Delete]
		.into_iter()
		.map(|method| {
			let mut route = super::workspace_download::contract();
			route.method = method;
			route.risk = Some(if method == Method::Head {
				RouteRisk::Private
			} else {
				RouteRisk::Change
			});
			route.summary = Some(
				match method {
					Method::Head => "Read the offset of a private resumable upload.",
					Method::Patch => "Continue a private resumable upload.",
					_ => "Cancel a private resumable upload.",
				}
				.into(),
			);
			route.download = false;
			route.input = route.input.with_secret_input(true);
			let upload = upload.clone();
			ActionDefinition::described_stream(
				route,
				Some(UPLOAD_BYTES as usize + 64 * 1024),
				move |request, host| {
					let upload = upload.clone();
					async move {
						if !is_resumable_route_upload(&request.metadata) {
							return Ok(StreamingResponse::buffered(Response::text(
								405,
								"Method not allowed",
							)));
						}
						Ok(super::workspace_upload::upload(request, &host, upload).await)
					}
				},
			)?.upload_continuation()
		})
		.collect()
}

/// Accepts raw bytes only after the host and workspace have admitted the caller.
async fn upload(request: StreamingRequest, host: &App, route: RouteContract) -> StreamingResponse {
	let Some(services) = host.provided::<DemoServices>() else {
		return StreamingResponse::buffered(error(503, "Application is unavailable."));
	};
	let mut caller = match workspace_route_caller(&services, &request.metadata, host).await {
		Ok(caller) => caller,
		Err(failure) => {
			return StreamingResponse::buffered(error(failure.status, &failure.message));
		}
	};
	let services = services.as_ref();
	let result = if is_resumable_route_upload(&request.metadata) {
		let id = caller.params.remove("file");
		serve_resumable_route_upload(
			request,
			&route,
			caller,
			ResumableRouteUpload {
				media: &services.media,
				staging: &services.notes_uploads,
				disk: Some(&services.notes_disk),
				id: id.as_deref(),
			},
			|args| authorized_library(services, args),
			describe_file,
		)
		.await
	} else {
		receive_route_upload(
			request,
			&route,
			caller,
			&services.media,
			Some(&services.notes_disk),
			|args| authorized_library(services, args),
		)
		.await
		.map(|item| response(201, describe_file(item)))
	};
	StreamingResponse::buffered(result.unwrap_or_else(workspaces::workspace_error))
}

/// Resolves the same owned workspace and media library for raw uploads and every resumable request.
async fn authorized_library(
	services: &DemoServices,
	args: RouteArguments,
) -> RouteResult<MediaLibrary> {
	let workspace = args
		.params
		.as_ref()
		.and_then(|params| params["organization"].as_str());
	let workspace =
		workspaces::require_workspace(&services.database, workspace, &args.caller.actor.id).await?;
	Ok(services
		.media
		.library_for(SCOPE, workspace, KEY, "Workspace files")
		.await?)
}

/// Uses the same public receipt for immediate and resumable delivery.
fn describe_file(item: VersionedItem) -> Value {
	json!({"file": {
		"id": item.id, "version": item.file.id, "name": item.file.name, "path": item.path,
		"mimeType": item.file.mime_type, "size": item.file.size,
	}})
}
