//! Structured log destination over the framework's bounded development event dispatcher.

use super::{LogError, LogFuture, LogTransport};
use crate::devtools::HttpEventDispatcher;
use serde_json::{json, Value};
use std::sync::Arc;

/// Log transport owns only its explicitly supplied dispatcher instance.
pub struct DevtoolsLogTransport {
	dispatcher: Arc<HttpEventDispatcher>,
	best_effort: bool,
}
impl DevtoolsLogTransport {
	/// Reuses the development event service without copying retry/batching policy into logging.
	pub fn new(dispatcher: Arc<HttpEventDispatcher>) -> Self {
		Self {
			dispatcher,
			best_effort: false,
		}
	}

	/// Keeps a process-configured monitoring receiver optional during flush and shutdown.
	pub(super) fn best_effort(dispatcher: Arc<HttpEventDispatcher>) -> Self {
		Self {
			dispatcher,
			best_effort: true,
		}
	}
}
impl LogTransport for DevtoolsLogTransport {
	/// Enqueues a normalized already-redacted event without awaiting HTTP delivery.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async move {
			let value: Value = serde_json::from_str(line)
				.map_err(|_| LogError("devtools log line is invalid JSON".into()))?;
			let _ = self.dispatcher.dispatch(record_to_devtools(&value));
			Ok(())
		})
	}
	/// Attempts one bounded flush and reports delivery failures for explicit transports.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			if self.dispatcher.flush().await || self.best_effort {
				Ok(())
			} else {
				Err(LogError(
					"devtools log delivery is pending or failed".into(),
				))
			}
		})
	}
	/// Closes and drains only the dispatcher supplied to this destination.
	fn close(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			self.dispatcher.close().await;
			Ok(())
		})
	}
}
/// Normalizes Rust and Pino-style fields into the shared development event envelope.
pub fn record_to_devtools(record: &Value) -> Value {
	let numeric = record
		.get("level")
		.and_then(Value::as_u64)
		.unwrap_or_else(|| match record.get("level").and_then(Value::as_str) {
			Some("trace") => 10,
			Some("debug") => 20,
			Some("warn") => 40,
			Some("error") => 50,
			Some("fatal") => 60,
			_ => 30,
		});
	let level = match numeric {
		10 => "trace",
		20 => "debug",
		40 => "warn",
		50 => "error",
		60 => "fatal",
		_ => "info",
	};
	let fields = record.get("fields").and_then(Value::as_object);
	let source = record
		.get("source")
		.or_else(|| fields.and_then(|fields| fields.get("source")))
		.and_then(Value::as_str)
		.filter(|value| !value.trim().is_empty())
		.unwrap_or("app");
	let timestamp = record
		.get("timestamp")
		.and_then(Value::as_str)
		.map(str::to_owned)
		.or_else(|| {
			record
				.get("time")
				.and_then(Value::as_i64)
				.and_then(chrono::DateTime::from_timestamp_millis)
				.map(|value| value.to_rfc3339())
		})
		.unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
	let message = record
		.get("message")
		.or_else(|| record.get("msg"))
		.and_then(Value::as_str)
		.unwrap_or("");
	let mut output = record.as_object().cloned().unwrap_or_default();
	for key in ["level", "message", "msg", "source", "time", "timestamp"] {
		output.remove(key);
	}
	output.extend(json!({"type":"log","id":ulid::Ulid::new().to_string(),"source":source,"timestamp":timestamp,"level":level,"numericLevel":numeric,"message":message}).as_object().expect("static event object").clone());
	Value::Object(output)
}
