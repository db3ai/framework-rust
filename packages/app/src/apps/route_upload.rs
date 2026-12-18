//! Receives admitted binary requests for managed media or app-owned storage.

use std::{future::Future, io};

use futures_util::StreamExt;
use serde_json::Value;
use tokio_util::io::{ReaderStream, StreamReader};

use crate::{
	http::{Request, Response, StreamError, StreamingRequest},
	media::{
		upload_kind_for_name, Media, MediaError, MediaLibrary, UploadError, UploadOptions,
		VersionedItem,
	},
	storage::{Reader, StorageError},
};

use super::{
	route_request::route_request_inputs, RouteArguments, RouteCaller, RouteContract, RouteFailure,
	RouteResult, RouteUpload,
};

/// Checks the upload's request metadata and resolves the authorized library before reading its body.
pub async fn receive_route_upload<F, Fut>(
	request: StreamingRequest,
	route: &RouteContract,
	caller: RouteCaller,
	media: &Media,
	disk: Option<&str>,
	authorize: F,
) -> RouteResult<VersionedItem>
where
	F: FnOnce(RouteArguments) -> Fut,
	Fut: Future<Output = RouteResult<MediaLibrary>>,
{
	let upload = route
		.upload
		.as_ref()
		.filter(|upload| !upload.stream)
		.ok_or_else(|| std::io::Error::other("route has no upload policy"))?;
	let args = route
		.input
		.parse_media(route_request_inputs(&request.metadata, caller))?;
	check_binary_body(&request.metadata)?;
	let library = authorize(args).await?;
	let name = raw_upload_name(&request.metadata)?;
	let max_bytes = upload.byte_limit(&name);
	let (_, reader) = request.into_reader();
	let result = media
		.store_upload(
			&library,
			reader,
			UploadOptions {
				name: &name,
				kinds: &upload.kinds,
				folder_path: &upload.folder_path,
				max_bytes,
				disk,
			},
		)
		.await;
	match result {
		Ok(item) => Ok(item),
		Err(error) => Err(route_upload_failure(error, &name, max_bytes)),
	}
}

/// An app-owned upload sink and its admission check. The writer consumes the stream to EOF.
pub struct StreamUpload<Accept, Write> {
	pub accept: Accept,
	pub write: Write,
}

/// Gives an admitted raw upload to the app while enforcing the declared byte limit.
pub async fn serve_stream_route_upload<Accept, Accepted, Write, Written>(
	request: StreamingRequest,
	route: &RouteContract,
	caller: RouteCaller,
	stream: StreamUpload<Accept, Write>,
) -> RouteResult<Response>
where
	Accept: FnOnce(RouteArguments, String) -> Accepted,
	Accepted: Future<Output = RouteResult<()>>,
	Write: FnOnce(RouteArguments, String, Reader) -> Written,
	Written: Future<Output = RouteResult<Value>>,
{
	let policy = route
		.upload
		.as_ref()
		.filter(|upload| upload.stream)
		.ok_or_else(|| io::Error::other("route has no stream upload writer"))?;
	let args = route
		.input
		.parse_media(route_request_inputs(&request.metadata, caller))?;
	check_binary_body(&request.metadata)?;
	let name = raw_upload_name(&request.metadata)?;
	check_stream_upload_name(policy, &name)?;
	(stream.accept)(args.clone(), name.clone()).await?;
	let limit = policy.byte_limit(&name);
	if request
		.metadata
		.headers
		.get("content-length")
		.and_then(|length| length.parse::<u64>().ok())
		.is_some_and(|length| length > limit)
	{
		return Err(stream_upload_too_large(&name, limit).into());
	}
	let (_, reader) = request.into_reader();
	let result = (stream.write)(args, name.clone(), limit_stream(reader, limit))
		.await
		.map_err(|error| stream_upload_failure(error, &name, limit))?;
	Ok(Response::json(
		route.status.unwrap_or(200),
		serde_json::to_vec(&result)?,
	))
}

/// Applies the optional filename allowlist before the app handles a stream.
pub(super) fn check_stream_upload_name(
	policy: &RouteUpload,
	name: &str,
) -> Result<(), RouteFailure> {
	if policy.kinds.is_empty() || upload_kind_for_name(name, &policy.kinds).is_some() {
		return Ok(());
	}
	Err(RouteFailure::new(
		400,
		format!(
			"Attach a file with one of these extensions: {}.",
			policy.accept
		),
	))
}

/// Requires the raw request to declare the supported binary representation.
fn check_binary_body(request: &Request) -> Result<(), RouteFailure> {
	let binary = request
		.headers
		.get("content-type")
		.and_then(|header| header.split(';').next())
		.is_some_and(|header| {
			header
				.trim()
				.eq_ignore_ascii_case("application/octet-stream")
		});
	if !binary {
		return Err(RouteFailure::new(
			400,
			"Send the file as application/octet-stream.",
		));
	}
	Ok(())
}

/// Reads the required encoded filename for a one-request upload.
fn raw_upload_name(request: &Request) -> Result<String, RouteFailure> {
	request
		.headers
		.get("x-file-name")
		.and_then(|value| decode_filename(value))
		.filter(|name| !name.is_empty())
		.ok_or_else(|| RouteFailure::new(400, "Send the file name in x-file-name."))
}

/// Stops a streamed write with an error instead of silently truncating at the byte boundary.
fn limit_stream(reader: Reader, mut remaining: u64) -> Reader {
	let chunks = ReaderStream::with_capacity(reader, 32 * 1024).map(move |chunk| {
		let chunk = chunk?;
		remaining = remaining
			.checked_sub(chunk.len() as u64)
			.ok_or_else(|| io::Error::other(StreamError::Limit))?;
		Ok::<_, io::Error>(chunk)
	});
	Box::pin(StreamReader::new(chunks))
}

/// Maps a stream's transport or provider size error into the route's public refusal.
fn stream_upload_failure(
	error: Box<dyn std::error::Error + Send + Sync>,
	name: &str,
	limit: u64,
) -> Box<dyn std::error::Error + Send + Sync> {
	let reached_limit = |error: &io::Error| {
		error
			.get_ref()
			.and_then(|source| source.downcast_ref::<StreamError>())
			== Some(&StreamError::Limit)
	};
	match error.downcast_ref::<StorageError>() {
		Some(StorageError::Limit) => stream_upload_too_large(name, limit).into(),
		Some(StorageError::Io(cause)) if reached_limit(cause) => {
			stream_upload_too_large(name, limit).into()
		}
		_ if error.downcast_ref::<io::Error>().is_some_and(reached_limit) => {
			stream_upload_too_large(name, limit).into()
		}
		_ => error,
	}
}

/// Reports a size refusal using the filename the client supplied.
pub(super) fn stream_upload_too_large(name: &str, limit: u64) -> RouteFailure {
	RouteFailure::new(400, format!("{name} is larger than {limit} bytes."))
}

/// Makes file refusals public while retaining private causes for unexpected failures.
pub(super) fn route_upload_failure(
	error: UploadError,
	name: &str,
	maximum: u64,
) -> Box<dyn std::error::Error + Send + Sync> {
	let error = match &error {
		UploadError::Failed(MediaError::Storage(StorageError::Io(cause)))
			if cause
				.get_ref()
				.and_then(|source| source.downcast_ref::<StreamError>())
				== Some(&StreamError::Limit) =>
		{
			UploadError::too_large(name, maximum)
		}
		_ => error,
	};
	match error {
		UploadError::Refused(message) => RouteFailure::new(400, message).into(),
		error => error.into(),
	}
}

/// Decodes a URI component while preserving literal plus characters in the filename.
pub(super) fn decode_filename(input: &str) -> Option<String> {
	let mut input = input.bytes();
	let mut decoded = Vec::new();
	while let Some(byte) = input.next() {
		if byte == b'%' {
			let high = char::from(input.next()?).to_digit(16)?;
			let low = char::from(input.next()?).to_digit(16)?;
			decoded.push((high * 16 + low) as u8);
		} else {
			decoded.push(byte);
		}
	}
	String::from_utf8(decoded).ok()
}
