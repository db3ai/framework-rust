//! Transport-neutral, backpressured request/response streams and SSE frames.

use super::{HttpError, Request, Response};
use crate::App;
use crate::storage::Reader;
use futures_util::{Stream, StreamExt};
use serde_json::Value;
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, Cursor};
use std::pin::Pin;
use std::sync::Arc;

/// Safe stream failure; response-body failures terminate delivery after headers are sent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamError {
	Limit,
	Transport,
	Closed,
}

impl StreamError {
	/// Produces a public input failure before any response has been committed.
	pub fn request_response(&self) -> Response {
		let mut response = match self {
			Self::Limit => Response::json(413, br#"{"message":"Payload too large."}"#.to_vec()),
			Self::Transport | Self::Closed => Response::json(400, br#"{"message":"Invalid request."}"#.to_vec()),
		};
		response.headers.insert("cache-control".into(), "no-store".into());
		response.headers.insert("x-content-type-options".into(), "nosniff".into());
		response
	}
}
impl std::fmt::Display for StreamError {
	/// Excludes internal transport details and buffered request bytes.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::Limit => "stream byte limit exceeded",
			Self::Transport => "stream transport failed",
			Self::Closed => "stream is closed",
		})
	}
}
impl std::error::Error for StreamError {}
/// Owned chunk stream; the HTTP transport pulls only when downstream capacity is available.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, StreamError>> + Send>>;
/// Streaming request metadata and an adapter-bounded body, without whole-body collection.
pub struct StreamingRequest {
	pub metadata: Request,
	pub body: ByteStream,
}
impl StreamingRequest {
	/// Converts the transport body to a backpressured reader usable by storage and other services.
	pub fn into_reader(self) -> (Request, Reader) {
		let chunks = self
			.body
			.map(|chunk| chunk.map(Cursor::new).map_err(io::Error::other));
		(
			self.metadata,
			Box::pin(tokio_util::io::StreamReader::new(chunks)),
		)
	}

	/// Collects only when the application explicitly chooses a bounded buffered operation.
	pub async fn read_bounded(mut self, max_bytes: usize) -> Result<(Request, Vec<u8>), HttpError> {
		if self.metadata.headers.get("content-length")
			.and_then(|length| length.parse::<u64>().ok())
			.is_some_and(|length| length > max_bytes as u64)
		{
			return Err(HttpError { status: 413, message: "Request body too large".into() });
		}
		let mut output = Vec::new();
		while let Some(chunk) = self.body.next().await {
			let chunk = chunk.map_err(|error| HttpError {
				status: if error == StreamError::Limit {
					413
				} else {
					400
				},
				message: error.to_string(),
			})?;
			if output
				.len()
				.checked_add(chunk.len())
				.is_none_or(|length| length > max_bytes)
			{
				return Err(HttpError {
					status: 413,
					message: "Request body too large".into(),
				});
			}
			output.extend(chunk);
		}
		Ok((self.metadata, output))
	}
}
/// An explicitly streamed response, distinct from ordinary buffered application actions.
pub struct StreamingResponse {
	pub status: u16,
	pub headers: BTreeMap<String, String>,
	pub body: ByteStream,
}
impl StreamingResponse {
	/// Streams a service reader with a fixed-size chunk buffer.
	pub fn from_reader(status: u16, headers: BTreeMap<String, String>, reader: Reader) -> Self {
		let body = tokio_util::io::ReaderStream::with_capacity(reader, 32 * 1024).map(|chunk| {
			chunk
				.map(|bytes| bytes.to_vec())
				.map_err(|_| StreamError::Transport)
		});
		Self {
			status,
			headers,
			body: Box::pin(body),
		}
	}

	/// Streams one ordinary response without changing its status or headers.
	pub fn buffered(response: Response) -> Self {
		Self {
			status: response.status,
			headers: response.headers,
			body: Box::pin(futures_util::stream::once(async move { Ok(response.body) })),
		}
	}
	/// Creates a bounded SSE channel whose dropped receiver cancels pending writes.
	pub fn sse(capacity: usize) -> Result<(SseSender, Self), &'static str> {
		if capacity == 0 || capacity > 4096 {
			return Err("SSE capacity must be between 1 and 4096");
		}
		let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
		let body = futures_util::stream::unfold(receiver, |mut receiver| async move {
			receiver.recv().await.map(|chunk| (Ok(chunk), receiver))
		});
		Ok((
			SseSender { sender },
			Self {
				status: 200,
				headers: BTreeMap::from([
					(
						"content-type".into(),
						"text/event-stream; charset=utf-8".into(),
					),
					("cache-control".into(), "no-store".into()),
					("x-accel-buffering".into(), "no".into()),
				]),
				body: Box::pin(body),
			},
		))
	}
}
/// Producer handle whose sends await bounded downstream capacity.
#[derive(Clone)]
pub struct SseSender {
	sender: tokio::sync::mpsc::Sender<Vec<u8>>,
}
impl SseSender {
	/// Sends a named JSON event while preventing frame delimiter injection.
	pub async fn send(&self, event: &str, data: &Value) -> Result<(), StreamError> {
		if event.is_empty()
			|| event.len() > 128
			|| !event
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
		{
			return Err(StreamError::Transport);
		}
		let data = data.to_string();
		if data.len() > 65536 {
			return Err(StreamError::Limit);
		}
		self.sender
			.send(format!("event: {event}\ndata: {data}\n\n").into_bytes())
			.await
			.map_err(|_| StreamError::Closed)
	}
	/// Waits for browser disconnect so an application producer can cancel external work.
	pub async fn closed(&self) {
		self.sender.closed().await;
	}
}
/// Future returned by a streaming route without importing any server adapter.
pub type StreamingFuture =
	Pin<Box<dyn Future<Output = Result<StreamingResponse, HttpError>> + Send>>;
/// Streaming route handler with explicit request ownership and application access.
pub type StreamingHandler =
	Arc<dyn Fn(StreamingRequest, Arc<App>) -> StreamingFuture + Send + Sync>;
