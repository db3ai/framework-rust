//! Serves privately authorized files and version information from described actions.

use std::{collections::BTreeMap, future::Future};

use serde_json::{Value, json};

use crate::{
	http::{Request, Response, StreamingResponse},
	media::{Media, MediaError, MediaFile, MediaLibrary},
};

use super::{
	RouteArguments, RouteCaller, RouteContract, RouteFailure, RouteResult,
	route_request::route_request_inputs,
};

const DOCUMENT_POLICY: &str = "sandbox allow-scripts allow-forms allow-popups allow-modals; default-src 'none'; script-src 'unsafe-inline' https:; style-src 'unsafe-inline' https:; img-src data: blob: https:; font-src data: https:; media-src data: blob: https:; form-action 'none'; frame-ancestors 'self'";

/// Resolves a described download after host admission through the application's library policy.
/// Returns the selected stream or the public history selected by the query.
pub async fn send_route_file<F, Fut>(
	request: &Request,
	route: &RouteContract,
	caller: RouteCaller,
	media: &Media,
	authorize: F,
) -> RouteResult<StreamingResponse>
where
	F: FnOnce(RouteArguments) -> Fut,
	Fut: Future<Output = RouteResult<MediaLibrary>>,
{
	let args = route.input.parse_media(route_request_inputs(request, caller))?;
	let id = args
		.params
		.as_ref()
		.and_then(|value| value.get("file"))
		.and_then(Value::as_str)
		.filter(|id| {
			id.len() == 26
				&& id
					.bytes()
					.all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
		})
		.ok_or_else(|| RouteFailure::new(400, "Name the file by its id."))?
		.to_owned();
	let query = args.query.as_ref().and_then(Value::as_object);
	let about = query.is_some_and(|query| query.contains_key("about"));
	let attachment = query.is_some_and(|query| query.contains_key("download"));
	let library = authorize(args).await?;
	let download = media
		.resolve_download(&library, &id)
		.await
		.map_err(download_error)?;
	if about {
		let versions = media
			.download_versions(&library, &download)
			.await
			.map_err(download_error)?;
		let file = &download.file;
		let mut response = Response::json(
			200,
			json!({
				"id": download.item_id.as_ref().unwrap_or(&file.id), "name": file.name,
				"mimeType": file.mime_type, "size": file.size, "version": file.id, "versions": versions,
			})
			.to_string(),
		);
		response
			.headers
			.insert("cache-control".into(), "no-store".into());
		return Ok(StreamingResponse::buffered(response));
	}
	let stream = media
		.read_file(&library, &download.file.id)
		.await
		.map_err(download_error)?;
	Ok(StreamingResponse::from_reader(
		200,
		file_headers(&download.file, download.pinned, attachment),
		stream,
	))
}

/// Keeps file content isolated and caches only immutable file references.
fn file_headers(file: &MediaFile, pinned: bool, attachment: bool) -> BTreeMap<String, String> {
	let mime_type = if file.mime_type.is_empty() {
		"application/octet-stream"
	} else {
		file.mime_type.as_str()
	};
	let content_type = if mime_type.starts_with("text/")
		|| matches!(mime_type, "image/svg+xml" | "application/json")
	{
		format!("{mime_type}; charset=utf-8")
	} else {
		mime_type.to_owned()
	};
	let disposition = if attachment { "attachment" } else { "inline" };
	let policy = if matches!(mime_type, "text/html" | "image/svg+xml") {
		DOCUMENT_POLICY
	} else {
		"default-src 'none'; frame-ancestors 'self'; sandbox"
	};
	let cache = if pinned {
		"private, max-age=31536000, immutable"
	} else {
		"private, no-cache"
	};
	let name = if file.name.is_empty() {
		"file"
	} else {
		file.name.as_str()
	};
	let mut headers = BTreeMap::from([
		("content-type".into(), content_type),
		(
			"content-disposition".into(),
			format!("{disposition}; filename*=UTF-8''{}", file_name(name)),
		),
		("x-content-type-options".into(), "nosniff".into()),
		("x-frame-options".into(), "SAMEORIGIN".into()),
		("content-security-policy".into(), policy.into()),
		("cross-origin-resource-policy".into(), "same-origin".into()),
		("cache-control".into(), cache.into()),
	]);
	if file.size > 0 {
		headers.insert("content-length".into(), file.size.to_string());
	}
	headers
}

/// Percent-encodes the filename's UTF-8 bytes using the public file response convention.
fn file_name(name: &str) -> String {
	const HEX: &[u8] = b"0123456789ABCDEF";
	let mut encoded = String::new();
	for byte in name.bytes() {
		if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
			encoded.push(char::from(byte));
		} else {
			encoded.push('%');
			encoded.push(char::from(HEX[(byte >> 4) as usize]));
			encoded.push(char::from(HEX[(byte & 15) as usize]));
		}
	}
	encoded
}

/// Reports missing scoped IDs without exposing internal storage failures.
fn download_error(error: MediaError) -> Box<dyn std::error::Error + Send + Sync> {
	match error {
		MediaError::Missing => RouteFailure::new(404, "That file is no longer available.").into(),
		error => error.into(),
	}
}
