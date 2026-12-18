//! Progress-based deadlines for one authenticated provider connection.

use std::future::Future;
use std::time::Duration;

use super::{AiError, ErrorKind, HttpProvider, PROVIDER_INACTIVITY_TIMEOUT_CODE};

pub(super) const DEFAULT_PROVIDER_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(240);

impl HttpProvider {
	/// Configures how long to wait for the provider's headers or the next body chunk.
	pub fn with_inactivity_timeout(mut self, timeout: Duration) -> Result<Self, AiError> {
		if timeout < Duration::from_millis(1) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI provider inactivity timeout must be at least one millisecond",
			));
		}
		self.inactivity_timeout = timeout;
		Ok(self)
	}

	/// Waits for one provider operation while preserving independent transport deadlines.
	pub(super) async fn wait_for_provider<T>(
		&self,
		reading: impl Future<Output = Result<T, reqwest::Error>>,
		failure: &'static str,
	) -> Result<T, AiError> {
		tokio::time::timeout(self.inactivity_timeout, reading)
			.await
			.map_err(|_| inactivity_error(self.inactivity_timeout))?
			.map_err(|error| {
				AiError::new(
					if error.is_timeout() {
						ErrorKind::Timeout
					} else {
						ErrorKind::Unavailable
					},
					failure,
				)
			})
	}

	/// Buffers a size-limited provider reply with a fresh wait for each response chunk.
	pub(super) async fn read_provider_bytes(
		&self,
		mut response: reqwest::Response,
		max_bytes: usize,
	) -> Result<Vec<u8>, AiError> {
		/// Reports a rejected body without retaining a provider response fragment.
		fn too_large() -> AiError {
			AiError::new(
				ErrorKind::InvalidOutput,
				"AI response body exceeded its byte budget",
			)
		}
		if max_bytes == 0
			|| response
				.content_length()
				.is_some_and(|length| length > max_bytes as u64)
		{
			return Err(too_large());
		}
		let mut body = Vec::new();
		while let Some(chunk) = self
			.wait_for_provider(response.chunk(), "AI response body could not be read")
			.await?
		{
			if chunk.len() > max_bytes.saturating_sub(body.len()) {
				return Err(too_large());
			}
			body.extend_from_slice(&chunk);
		}
		Ok(body)
	}
}

/// Formats the shared safe provider diagnostic in the configured timer units.
fn inactivity_error(timeout: Duration) -> AiError {
	let wait = if timeout < Duration::from_secs(1) {
		format!("{}ms", timeout.as_millis())
	} else {
		format!("{}s", (timeout.as_secs_f64() * 10.0).round() / 10.0)
	};
	let mut error = AiError::new(
		ErrorKind::Timeout,
		format!("AI provider sent nothing for {wait}; the request appears stuck."),
	);
	error.code = Some(PROVIDER_INACTIVITY_TIMEOUT_CODE.into());
	error
}

/// Keeps an interrupted stream terminal after the provider has sent an accepted event.
pub(super) fn stop_after_output(mut error: AiError, observed: bool) -> AiError {
	if observed && error.code.as_deref() == Some(PROVIDER_INACTIVITY_TIMEOUT_CODE) {
		error.kind = ErrorKind::InvalidOutput;
		error
			.message
			.push_str(" This run stopped to prevent unsafe replay.");
	}
	error
}
