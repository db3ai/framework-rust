//! Request-local correlation shared by HTTP adapters and application log calls.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;

use super::{Level, Log};

/// Logs one HTTP lifecycle and binds its identifier while the handler is running.
pub struct RequestLog {
	log: Arc<Log>,
	id: String,
	started: Instant,
	finished: bool,
}

impl RequestLog {
	/// Records request arrival using the path without its query values.
	pub fn start(log: Arc<Log>, method: &str, path: &str) -> Self {
		let request = Self {
			log,
			id: ulid::Ulid::new().to_string(),
			started: Instant::now(),
			finished: false,
		};
		let _ = request.log.write(
			Level::Info,
			"incoming request",
			BTreeMap::from([
				("reqId".into(), json!(request.id)),
				("req".into(), json!({"method": method, "url": path})),
			]),
		);
		request
	}

	/// Shares this request's identifier with logs emitted while the handler runs.
	pub async fn scope<F: Future>(&self, operation: F) -> F::Output {
		self.log
			.scope(
				serde_json::Map::from_iter([("reqId".into(), json!(self.id))]),
				operation,
			)
			.await
	}

	/// Records the final status with an elapsed time measured in milliseconds.
	pub fn complete(mut self, status: u16) {
		self.finished = true;
		let _ = self.log.write(
			Level::Info,
			"request completed",
			BTreeMap::from([
				("reqId".into(), json!(self.id)),
				("res".into(), json!({"statusCode": status})),
				(
					"responseTime".into(),
					json!(self.started.elapsed().as_secs_f64() * 1000.0),
				),
			]),
		);
	}
}

impl Drop for RequestLog {
	/// Records cancellation when a request is dropped before the adapter produces a response.
	fn drop(&mut self) {
		if !self.finished {
			let _ = self.log.write(
				Level::Warn,
				"request aborted",
				BTreeMap::from([("reqId".into(), json!(self.id))]),
			);
		}
	}
}
