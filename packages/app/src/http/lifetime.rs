//! Cancellation for work owned by a buffered request or a streamed response.

use std::task::Poll;

use crate::queue::Cancellation;
use crate::server::{App, RequestValues};

use super::ByteStream;

const REQUEST_CANCELLATION: &str = "db3.http.request-cancellation";

/// A read-only signal for the end of an application's HTTP request lifetime.
#[derive(Clone, Debug)]
pub struct RequestCancellation(Cancellation);

impl RequestCancellation {
	/// Reports whether the request completed or its transport was lost.
	pub fn is_cancelled(&self) -> bool {
		self.0.is_cancelled()
	}

	/// Waits until the request ends, including when it ended before this observer started.
	pub async fn cancelled(&self) {
		self.0.cancelled().await;
	}
}

/// Gives an HTTP handler a signal it can pass to work that belongs to its request.
///
/// Buffered work ends with dispatch. Streamed work ends when the body finishes,
/// fails or is dropped by the adapter. Each route has an independent signal.
pub fn request_cancellation(app: &App) -> Option<RequestCancellation> {
	app.request_context()
		.get::<RequestCancellation>(REQUEST_CANCELLATION)
		.as_deref()
		.cloned()
}

/// Owns cancellation until buffered dispatch or deferred output is finished.
pub(super) struct RequestLifetime(Cancellation);

impl RequestLifetime {
	/// Starts an uncancelled lifetime for one admitted request.
	pub(super) fn new() -> Self {
		Self(Cancellation::new())
	}

	/// Seeds a fresh context with the read-only handle exposed to the application.
	pub(super) fn initial_values(&self) -> RequestValues {
		let mut values = RequestValues::default();
		values.set(REQUEST_CANCELLATION, RequestCancellation(self.0.clone()));
		values
	}

	/// Holds the lifetime through streaming output and releases it on every terminal result.
	pub(super) fn track(self, mut body: ByteStream) -> ByteStream {
		let mut lifetime = Some(self);
		Box::pin(futures_util::stream::poll_fn(move |context| {
			let result = body.as_mut().poll_next(context);
			if matches!(result, Poll::Ready(None | Some(Err(_)))) {
				drop(lifetime.take());
			}
			result
		}))
	}
}

impl Drop for RequestLifetime {
	/// Wakes request-owned observers when dispatch or the response body is released.
	fn drop(&mut self) {
		self.0.cancel();
	}
}
