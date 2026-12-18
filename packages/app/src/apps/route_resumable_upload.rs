//! HTTP adaptation for managed and app-owned uploads that span multiple requests.

use std::{collections::BTreeMap, future::Future};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;

use crate::{
	http::{Method, Request, Response, StreamingRequest},
	media::{
		Media, MediaLibrary, ResumableUploadError, ResumableUploads, UploadError, UploadOptions,
		UploadProgress, VersionedItem,
	},
	storage::Reader,
};

use super::{
	route_request::route_request_inputs,
	route_upload::{
		check_stream_upload_name, decode_filename, route_upload_failure, stream_upload_too_large,
		StreamUpload,
	},
	RouteArguments, RouteCaller, RouteContract, RouteFailure, RouteResult, RouteUpload,
};

const VERSION: &str = "1.0.0";
const PART_TYPE: &str = "application/offset+octet-stream";

/// The managed store, app-owned staging directory and continuation address for one request.
pub struct ResumableRouteUpload<'a> {
	pub media: &'a Media,
	pub staging: &'a ResumableUploads,
	pub disk: Option<&'a str>,
	pub id: Option<&'a str>,
}

/// The authorized address and directory for one resumable session operation.
struct UploadSession<'a> {
	staging: &'a ResumableUploads,
	id: &'a str,
	owner: &'a str,
	scope: &'a str,
}

/// Identifies a resumable request before the application selects its normal raw upload handler.
pub fn is_resumable_route_upload(request: &Request) -> bool {
	request
		.headers
		.get("tus-resumable")
		.is_some_and(|header| !header.is_empty())
		&& match request.method {
			Method::Post => request
				.headers
				.get("upload-length")
				.is_some_and(|header| !header.is_empty()),
			Method::Head | Method::Patch | Method::Delete => true,
			_ => false,
		}
}

/// Runs the route's normal authorization before reading or changing a resumable session.
///
/// Supply the same path bindings as the original upload route. Pass the continuation ID
/// separately so it does not become part of the upload's scope.
pub async fn serve_resumable_route_upload<F, Fut, Describe>(
	request: StreamingRequest,
	route: &RouteContract,
	caller: RouteCaller,
	target: ResumableRouteUpload<'_>,
	authorize: F,
	describe: Describe,
) -> RouteResult<Response>
where
	F: FnOnce(RouteArguments) -> Fut,
	Fut: Future<Output = RouteResult<MediaLibrary>>,
	Describe: FnOnce(VersionedItem) -> Value,
{
	let policy = route
		.upload
		.as_ref()
		.filter(|upload| !upload.stream)
		.ok_or_else(|| RouteFailure::new(503, "Resumable uploads are unavailable."))?;
	let arguments = route
		.input
		.parse_media(route_request_inputs(&request.metadata, caller))?;
	let owner = arguments.caller.actor.id.clone();
	let bindings = serde_json::to_string(&arguments.caller.params)?;
	let library = authorize(arguments).await?;
	let scope = format!("{} {} {} {bindings}", route.app_id, route.path, library.id);
	let session = UploadSession {
		staging: target.staging,
		id: target.id.unwrap_or_default(),
		owner: &owner,
		scope: &scope,
	};
	serve_resumable_upload(
		request,
		route,
		policy,
		session,
		|_| std::future::ready(Ok(())),
		|progress, input| async move {
			let item = target
				.media
				.store_resumed_upload(
					&library,
					input,
					UploadOptions {
						name: &progress.name,
						kinds: &policy.kinds,
						folder_path: &policy.folder_path,
						max_bytes: policy.byte_limit(&progress.name),
						disk: target.disk,
					},
					&progress.id,
				)
				.await?;
			Ok(describe(item))
		},
	)
	.await
}

/// Gives an admitted app-owned writer the full upload after its final part.
///
/// The host enforces the route's authentication and feature guards on every request.
/// The writer's admission callback checks its current destination at start and publication.
pub async fn serve_resumable_stream_route_upload<Accept, Accepted, Write, Written>(
	request: StreamingRequest,
	route: &RouteContract,
	caller: RouteCaller,
	staging: &ResumableUploads,
	id: Option<&str>,
	stream: StreamUpload<Accept, Write>,
) -> RouteResult<Response>
where
	Accept: Fn(RouteArguments, String) -> Accepted,
	Accepted: Future<Output = RouteResult<()>>,
	Write: FnOnce(RouteArguments, String, Reader) -> Written,
	Written: Future<Output = RouteResult<Value>>,
{
	let policy = route
		.upload
		.as_ref()
		.filter(|upload| upload.stream)
		.ok_or_else(|| RouteFailure::new(503, "Resumable uploads are unavailable."))?;
	let arguments = route
		.input
		.parse_media(route_request_inputs(&request.metadata, caller))?;
	let owner = arguments.caller.actor.id.clone();
	let bindings = serde_json::to_string(&arguments.caller.params)?;
	let scope = format!("{} {} {bindings}", route.app_id, route.path);
	let session = UploadSession {
		staging,
		id: id.unwrap_or_default(),
		owner: &owner,
		scope: &scope,
	};
	let initial_arguments = arguments.clone();
	let accept = &stream.accept;
	let write = stream.write;
	serve_resumable_upload(
		request,
		route,
		policy,
		session,
		move |name| accept(initial_arguments, name),
		move |progress, input| async move {
			check_stream_upload_name(policy, &progress.name)?;
			accept(arguments.clone(), progress.name.clone()).await?;
			let limit = policy.byte_limit(&progress.name);
			if progress.length > limit {
				return Err(stream_upload_too_large(&progress.name, limit).into());
			}
			write(arguments, progress.name, input).await
		},
	)
	.await
}

/// Implements the shared Tus state machine for either file publication path.
async fn serve_resumable_upload<Accept, Accepted, Publish, Published>(
	request: StreamingRequest,
	route: &RouteContract,
	policy: &RouteUpload,
	session: UploadSession<'_>,
	accept: Accept,
	publish: Publish,
) -> RouteResult<Response>
where
	Accept: FnOnce(String) -> Accepted,
	Accepted: Future<Output = RouteResult<()>>,
	Publish: FnOnce(UploadProgress, Reader) -> Published,
	Published: Future<Output = RouteResult<Value>>,
{
	let UploadSession {
		staging,
		id,
		owner,
		scope,
	} = session;
	match request.metadata.method {
		Method::Post => begin(&request.metadata, staging, policy, owner, scope, accept).await,
		Method::Head => {
			let progress = staging
				.progress(id, owner, scope)
				.await
				.map_err(resumable_failure)?;
			let mut response = protocol_response(200, Some(progress.offset));
			response
				.headers
				.insert("upload-length".into(), progress.length.to_string());
			Ok(response)
		}
		Method::Delete => {
			let upload = staging
				.claim(id, owner, scope)
				.await
				.map_err(resumable_failure)?;
			upload.cancel().await.map_err(resumable_failure)?;
			Ok(protocol_response(204, None))
		}
		Method::Patch => {
			let offset = part_offset(&request.metadata)?;
			let mut upload = staging
				.claim(id, owner, scope)
				.await
				.map_err(resumable_failure)?;
			let progress = upload.progress();
			if let Some(result) = progress.result {
				return receipt(200, progress.offset, result);
			}
			let (_, reader) = request.into_reader();
			if policy.stream && policy.kinds.is_empty() {
				upload
					.append_stream(offset, reader)
					.await
					.map_err(resumable_failure)?;
			} else {
				upload
					.append(offset, reader, &policy.kinds)
					.await
					.map_err(resumable_failure)?;
			}
			let progress = upload.progress();
			if progress.offset < progress.length {
				return Ok(protocol_response(204, Some(progress.offset)));
			}
			let input = upload.open().await.map_err(resumable_failure)?;
			let (offset, name) = (progress.offset, progress.name.clone());
			let result = match publish(progress, input).await {
				Ok(result) => result,
				Err(error) => {
					let error = error.downcast::<UploadError>()?;
					if matches!(*error, UploadError::Refused(_)) {
						upload.cancel().await.map_err(resumable_failure)?;
					}
					return Err(route_upload_failure(
						*error,
						&name,
						policy.byte_limit(&name),
					));
				}
			};
			let response = receipt(route.status.unwrap_or(200), offset, result.clone())?;
			upload.finish(result).await.map_err(resumable_failure)?;
			Ok(response)
		}
		_ => Err(RouteFailure::new(405, "Unsupported upload method.").into()),
	}
}

/// Reserves an upload and gives the client a same-route continuation address.
async fn begin<Accept, Accepted>(
	request: &Request,
	staging: &ResumableUploads,
	policy: &RouteUpload,
	owner: &str,
	scope: &str,
	accept: Accept,
) -> RouteResult<Response>
where
	Accept: FnOnce(String) -> Accepted,
	Accepted: Future<Output = RouteResult<()>>,
{
	let name = file_name(request)
		.filter(|name| !name.is_empty())
		.ok_or_else(|| {
			RouteFailure::new(400, "Send the file name in x-file-name or Upload-Metadata.")
		})?;
	let length = request
		.headers
		.get("upload-length")
		.and_then(|header| header.trim().parse().ok())
		.ok_or_else(|| RouteFailure::new(400, "Send a positive Upload-Length."))?;
	let max_bytes = policy.byte_limit(&name);
	let progress = if policy.stream {
		check_stream_upload_name(policy, &name)?;
		accept(name.clone()).await?;
		staging
			.begin_stream(owner, scope, name, length, max_bytes)
			.await
	} else {
		staging
			.begin(
				owner,
				scope,
				length,
				UploadOptions {
					name: &name,
					kinds: &policy.kinds,
					folder_path: &policy.folder_path,
					max_bytes,
					disk: None,
				},
			)
			.await
	}
	.map_err(resumable_failure)?;
	let mut address = format!("{}/{}", request.path.trim_end_matches('/'), progress.id);
	if let Some(query) = &request.query {
		address.push('?');
		address.push_str(query);
	}
	let mut response = protocol_response(201, Some(0));
	response.headers.insert("location".into(), address);
	Ok(response)
}

/// Accepts either a URI-encoded framework header or an encoded Tus filename.
fn file_name(request: &Request) -> Option<String> {
	if let Some(header) = request
		.headers
		.get("x-file-name")
		.filter(|header| !header.is_empty())
	{
		return decode_filename(header);
	}
	let metadata = request.headers.get("upload-metadata")?;
	let (_, encoded) = metadata
		.split(',')
		.filter_map(|item| item.trim().split_once(' '))
		.find(|(key, _)| matches!(*key, "filename" | "name"))?;
	String::from_utf8(STANDARD.decode(encoded).ok()?).ok()
}

/// Requires the standard patch representation and a nonnegative safe byte offset.
fn part_offset(request: &Request) -> Result<u64, RouteFailure> {
	if request.headers.get("content-type").map(String::as_str) != Some(PART_TYPE) {
		return Err(RouteFailure::new(
			400,
			format!("Send each part as {PART_TYPE}."),
		));
	}
	request
		.headers
		.get("upload-offset")
		.and_then(|header| header.trim().parse::<u64>().ok())
		.filter(|offset| *offset < 1 << 53)
		.ok_or_else(|| RouteFailure::new(400, "Send Upload-Offset."))
}

/// Provides the protocol version and prevents caches from retaining private offsets.
fn protocol_response(status: u16, offset: Option<u64>) -> Response {
	let mut headers = BTreeMap::from([
		("tus-resumable".into(), VERSION.into()),
		("cache-control".into(), "no-store".into()),
	]);
	if let Some(offset) = offset {
		headers.insert("upload-offset".into(), offset.to_string());
	}
	Response {
		status,
		headers,
		body: Vec::new(),
	}
}

/// Sends the application's JSON file representation with the final byte offset.
fn receipt(status: u16, offset: u64, result: Value) -> RouteResult<Response> {
	let mut response = protocol_response(status, Some(offset));
	response.headers.insert(
		"content-type".into(),
		"application/json; charset=utf-8".into(),
	);
	response.body = serde_json::to_vec(&result)?;
	Ok(response)
}

/// Exposes session refusals while retaining internal storage causes.
fn resumable_failure(error: ResumableUploadError) -> Box<dyn std::error::Error + Send + Sync> {
	match error {
		ResumableUploadError::Missing => RouteFailure::new(
			404,
			"This upload has expired or was cancelled. Start it again.",
		)
		.into(),
		ResumableUploadError::Conflict => RouteFailure::new(409, error.to_string()).into(),
		ResumableUploadError::Refused(message) => RouteFailure::new(400, message).into(),
		ResumableUploadError::Storage(_) => error.into(),
	}
}
