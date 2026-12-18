//! Structured logging with redaction before delivery and bounded independent transport ownership.

mod configured;
mod devtools;
mod email;
mod http;
mod request;
pub use configured::{ConsoleFormat, LogDestination, LogOptions, LogRoute};
pub use devtools::{record_to_devtools, DevtoolsLogTransport};
pub use email::{EmailLogOptions, EmailLogTransport};
pub use http::{
	BodyCapture, BodyInput, ExchangeExclusion, HttpExchangeMonitor, HttpExchangeOptions,
};
pub use request::RequestLog;

use futures_util::future::{BoxFuture, Shared};
use futures_util::FutureExt;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// Stable severity in increasing admission order.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
	Trace,
	Debug,
	Info,
	Warn,
	Error,
	Fatal,
	Silent,
}
/// Redacted complete record shared with every selected destination.
#[derive(Clone, Debug, Serialize)]
pub struct Record {
	pub timestamp: String,
	pub level: Level,
	pub message: String,
	pub fields: BTreeMap<String, Value>,
}
/// Safe destination failure without original log contents or provider credentials.
#[derive(Clone, Debug)]
pub struct LogError(pub String);
impl std::fmt::Display for LogError {
	/// Formats the safe operational category only.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}
impl std::error::Error for LogError {}
/// Sendable destination operation used by owned transport workers.
pub type LogFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, LogError>> + Send + 'a>>;
/// A destination receives only already-redacted complete JSON lines.
pub trait LogTransport: Send + Sync {
	/// Accepts one complete line; remote transports should queue their own bounded delivery.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()>;
	/// Drains accepted output within the transport's configured deadline.
	fn flush(&self) -> LogFuture<'_, ()>;
	/// Releases owned resources once after logger admission ends.
	fn close(&self) -> LogFuture<'_, ()> {
		Box::pin(async { Ok(()) })
	}
	/// Prevents error-email delivery from recursively creating another error email.
	fn skip_email_recursion(&self) -> bool {
		false
	}
}
/// Append-only JSON log file with explicit handle release.
pub struct FileTransport {
	file: tokio::sync::Mutex<Option<tokio::fs::File>>,
}
impl FileTransport {
	/// Opens an explicit path without truncating the existing log history.
	pub async fn open(path: impl AsRef<std::path::Path>) -> Result<Self, LogError> {
		let file = tokio::fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(path)
			.await
			.map_err(|_| LogError("log file open failed".into()))?;
		Ok(Self {
			file: tokio::sync::Mutex::new(Some(file)),
		})
	}
}
impl LogTransport for FileTransport {
	/// Appends a complete record within the file's asynchronous process-local lock.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async move {
			let mut file = self.file.lock().await;
			let file = file
				.as_mut()
				.ok_or_else(|| LogError("log file is closed".into()))?;
			let complete = format!("{line}\n");
			file.write_all(complete.as_bytes())
				.await
				.map_err(|_| LogError("log write failed".into()))
		})
	}
	/// Flushes buffered bytes without claiming fsync durability.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			if let Some(file) = self.file.lock().await.as_mut() {
				file.flush()
					.await
					.map_err(|_| LogError("log flush failed".into()))?;
			}
			Ok(())
		})
	}
	/// Flushes and drops the owned file even when the transport is retained elsewhere.
	fn close(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			if let Some(mut file) = self.file.lock().await.take() {
				file.flush()
					.await
					.map_err(|_| LogError("log close flush failed".into()))?;
			}
			Ok(())
		})
	}
}
/// Messages preserve record/barrier ordering without serializing raw application data later.
enum Message {
	Record(Level, String, bool),
	Flush(tokio::sync::oneshot::Sender<Result<(), LogError>>),
	Stop(tokio::sync::oneshot::Sender<Result<(), LogError>>),
}
type CloseResult = Shared<BoxFuture<'static, Result<(), LogError>>>;
type RoutedTransport = (Level, Arc<dyn LogTransport>);
/// Shared worker state, owned destination list and bounded diagnostics.
struct State {
	sender: Mutex<Option<tokio::sync::mpsc::Sender<Message>>>,
	task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
	transports: Arc<Vec<RoutedTransport>>,
	dropped: AtomicU64,
	failures: Arc<AtomicU64>,
	closing: Mutex<Option<CloseResult>>,
}
/// Child-capable logger with immutable bindings and shared dynamic minimum severity.
#[derive(Clone)]
pub struct Log {
	state: Arc<State>,
	bindings: BTreeMap<String, Value>,
	level: Arc<AtomicU8>,
	redact: Arc<Vec<String>>,
	platform_records: bool,
}
tokio::task_local! {static CONTEXT:Map<String,Value>;}
impl Log {
	/// Starts a bounded worker whose destinations receive sanitized data only.
	pub fn new(
		transports: Vec<Arc<dyn LogTransport>>,
		level: Level,
		capacity: usize,
	) -> Result<Self, LogError> {
		Self::with_routes(
			transports.into_iter().map(|transport| (Level::Trace, transport)).collect(),
			level,
			capacity,
		)
	}

	/// Starts a logger with an independent minimum severity on each destination.
	fn with_routes(
		transports: Vec<RoutedTransport>,
		level: Level,
		capacity: usize,
	) -> Result<Self, LogError> {
		if capacity == 0 {
			return Err(LogError("log capacity must be positive".into()));
		}
		let runtime = tokio::runtime::Handle::try_current()
			.map_err(|_| LogError("logger requires an asynchronous runtime".into()))?;
		let (sender, mut receiver) = tokio::sync::mpsc::channel(capacity);
		let failures = Arc::new(AtomicU64::new(0));
		let failed = failures.clone();
		let transports = Arc::new(transports);
		let outputs = transports.clone();
		let task = runtime.spawn(async move {
			while let Some(message) = receiver.recv().await {
				match message {
					Message::Record(level, line, from_email) => {
						let writes = outputs
							.iter()
							.filter(|(minimum, transport)| level >= *minimum
								&& (!from_email || !transport.skip_email_recursion()))
							.map(|(_, transport)| async {
								if !matches!(
									tokio::time::timeout(
										Duration::from_secs(5),
										transport.write(&line)
									)
									.await,
									Ok(Ok(()))
								) {
									failed.fetch_add(1, Ordering::Relaxed);
								}
							});
						futures_util::future::join_all(writes).await;
					}
					Message::Flush(reply) => {
						let result = flush_outputs(&outputs, &failed).await;
						let _ = reply.send(result);
					}
					Message::Stop(reply) => {
						let result = flush_outputs(&outputs, &failed).await;
						let _ = reply.send(result);
						break;
					}
				}
			}
		});
		Ok(Self {
			state: Arc::new(State {
				sender: Mutex::new(Some(sender)),
				task: tokio::sync::Mutex::new(Some(task)),
				transports,
				dropped: AtomicU64::new(0),
				failures,
				closing: Mutex::new(None),
			}),
			bindings: BTreeMap::new(),
			level: Arc::new(AtomicU8::new(level as u8)),
			redact: Arc::new(
				vec![
					"password",
					"passwd",
					"passphrase",
					"token",
					"access_token",
					"refresh_token",
					"authorization",
					"proxy-authorization",
					"cookie",
					"set-cookie",
					"secret",
					"client_secret",
					"api_key",
					"apikey",
					"x-api-key",
				]
				.into_iter()
				.map(str::to_owned)
				.collect(),
			),
			platform_records: false,
		})
	}
	/// Shares destinations while adding immutable record context.
	pub fn child(&self, bindings: BTreeMap<String, Value>) -> Self {
		let mut child = self.clone();
		child.bindings.extend(bindings);
		child
	}
	/// Adds field names or dotted wildcard paths to pre-delivery redaction.
	pub fn redact(mut self, names: Vec<String>) -> Self {
		self.redact = Arc::new(self.redact.iter().cloned().chain(names).collect());
		self
	}
	/// Reads the current shared severity without constructing or consulting any destination.
	pub fn level(&self) -> Level {
		match self.level.load(Ordering::Relaxed) {
			0 => Level::Trace,
			1 => Level::Debug,
			2 => Level::Info,
			3 => Level::Warn,
			4 => Level::Error,
			5 => Level::Fatal,
			_ => Level::Silent,
		}
	}
	/// Changes admission severity for this logger and its existing children.
	pub fn set_level(&self, level: Level) {
		self.level.store(level as u8, Ordering::Relaxed);
	}
	/// Merges a nested async scope while isolating it from concurrent request contexts.
	pub async fn scope<F: Future>(&self, bindings: Map<String, Value>, future: F) -> F::Output {
		let mut merged = CONTEXT.try_with(Clone::clone).unwrap_or_default();
		merged.extend(bindings);
		CONTEXT.scope(merged, future).await
	}
	/// Accepts a redacted record without blocking application execution on a destination.
	pub fn write(
		&self,
		level: Level,
		message: impl Into<String>,
		fields: BTreeMap<String, Value>,
	) -> Result<(), LogError> {
		if level < self.level() || level == Level::Silent {
			return Ok(());
		}
		let mut bindings = self.bindings.clone();
		let _ = CONTEXT.try_with(|context| {
			bindings.extend(
				context
					.iter()
					.map(|(key, value)| (key.clone(), value.clone())),
			)
		});
		bindings.extend(fields);
		let mut fields = serde_json::to_value(bindings)
			.map_err(|_| LogError("log serialization failed".into()))?;
		redact_value(&mut fields, &self.redact);
		for path in self
			.redact
			.iter()
			.filter(|name| name.contains('.') || name.contains('['))
		{
			let normalized = path.replace("[*]", ".*");
			let segments: Vec<_> = normalized.split('.').collect();
			redact_path(&mut fields, &segments);
		}
		let now = chrono::Utc::now();
		let message = message.into();
		let line = if self.platform_records {
			fields["time"] = now.timestamp_millis().into();
			fields["level"] = ((level as u8 + 1) * 10).into();
			fields["msg"] = message.into();
			serde_json::to_string(&fields)
		} else {
			serde_json::to_string(&Record {
				timestamp: now.to_rfc3339(),
				level,
				message,
				fields: serde_json::from_value(fields)
					.map_err(|_| LogError("log serialization failed".into()))?,
			})
		}.map_err(|_| LogError("log serialization failed".into()))?;
		if line.len() > 256 * 1024 {
			return Err(LogError("log record exceeds its byte budget".into()));
		}
		let sender = self
			.state
			.sender
			.lock()
			.expect("log sender lock")
			.clone()
			.ok_or_else(|| LogError("logger is closed".into()))?;
		sender
			.try_send(Message::Record(level, line, email::delivering()))
			.map_err(|_| {
				self.state.dropped.fetch_add(1, Ordering::Relaxed);
				LogError("log queue is full or closed".into())
			})
	}
	/// Reports admission drops without retaining rejected private records.
	pub fn dropped(&self) -> u64 {
		self.state.dropped.load(Ordering::Relaxed)
	}
	/// Reports contained destination errors without exposing provider diagnostics.
	pub fn failures(&self) -> u64 {
		self.state.failures.load(Ordering::Relaxed)
	}
	/// Waits for accepted records preceding this bounded barrier.
	pub async fn flush(&self) -> Result<(), LogError> {
		let sender = self
			.state
			.sender
			.lock()
			.expect("log sender lock")
			.clone()
			.ok_or_else(|| LogError("logger is closed".into()))?;
		let (tx, rx) = tokio::sync::oneshot::channel();
		tokio::time::timeout(Duration::from_secs(10), async {
			sender
				.send(Message::Flush(tx))
				.await
				.map_err(|_| LogError("log worker stopped".into()))?;
			rx.await
				.map_err(|_| LogError("log worker stopped".into()))?
		})
		.await
		.map_err(|_| LogError("log flush timed out".into()))?
	}
	/// Shares one owned shutdown across callers and closes every destination once.
	pub async fn close(&self) -> Result<(), LogError> {
		let result = {
			let mut closing = self.state.closing.lock().expect("log closing lock");
			if let Some(result) = closing.as_ref() {
				result.clone()
			} else {
				let (tx, rx) = tokio::sync::oneshot::channel();
				let result = async move {
					rx.await
						.unwrap_or_else(|_| Err(LogError("log shutdown task stopped".into())))
				}
				.boxed()
				.shared();
				*closing = Some(result.clone());
				let sender = self.state.sender.lock().expect("log sender lock").take();
				let state = self.state.clone();
				tokio::spawn(async move {
					let mut result = Ok(());
					if let Some(sender) = sender {
						let (tx, rx) = tokio::sync::oneshot::channel();
						let stopped = tokio::time::timeout(Duration::from_secs(5), async {
							sender
								.send(Message::Stop(tx))
								.await
								.map_err(|_| LogError("log worker stopped".into()))?;
							rx.await
								.map_err(|_| LogError("log worker stopped".into()))?
						})
						.await;
						if !matches!(stopped, Ok(Ok(()))) {
							result = Err(LogError("log shutdown drain failed or timed out".into()));
						}
					}
					if let Some(task) = state.task.lock().await.take() {
						if !task.is_finished() {
							task.abort();
						}
						let _ = task.await;
					}
					let outcomes =
						futures_util::future::join_all(state.transports.iter().map(|(_, transport)| {
							tokio::time::timeout(Duration::from_secs(5), transport.close())
						}))
						.await;
					for outcome in outcomes {
						if !matches!(outcome, Ok(Ok(()))) {
							state.failures.fetch_add(1, Ordering::Relaxed);
							result = Err(LogError("log destination close failed".into()));
						}
					}
					let _ = tx.send(result);
				});
				result
			}
		};
		result.await
	}
}
/// Flushes every destination even when a sibling fails or does not complete.
async fn flush_outputs(
	outputs: &[RoutedTransport],
	failures: &AtomicU64,
) -> Result<(), LogError> {
	let results = futures_util::future::join_all(
		outputs
			.iter()
			.map(|(_, transport)| tokio::time::timeout(Duration::from_secs(5), transport.flush())),
	)
	.await;
	let mut outcome = Ok(());
	for result in results {
		if !matches!(result, Ok(Ok(()))) {
			failures.fetch_add(1, Ordering::Relaxed);
			outcome = Err(LogError("log destination flush failed".into()));
		}
	}
	outcome
}
/// Recursively removes credential-bearing field names before any output line is created.
fn redact_value(value: &mut Value, names: &[String]) {
	match value {
		Value::Object(values) => {
			for (key, value) in values {
				let key = canonical_name(key);
				if names
					.iter()
					.any(|name| !name.contains('.') && canonical_name(name) == key)
				{
					*value = "[Redacted]".into();
				} else {
					redact_value(value, names);
				}
			}
		}
		Value::Array(values) => {
			for value in values {
				redact_value(value, names);
			}
		}
		_ => {}
	}
}
/// Normalizes common header/field spelling variants for case-insensitive redaction.
fn canonical_name(name: &str) -> String {
	name.chars()
		.filter(|character| !matches!(character, '-' | '_'))
		.flat_map(char::to_lowercase)
		.collect()
}
/// Applies explicitly configured dotted wildcard paths without evaluating expressions.
fn redact_path(value: &mut Value, path: &[&str]) {
	let Some((head, tail)) = path.split_first() else {
		*value = "[Redacted]".into();
		return;
	};
	match value {
		Value::Object(values) => {
			if *head == "*" {
				for value in values.values_mut() {
					redact_path(value, tail);
				}
			} else if let Some(value) = values.get_mut(*head) {
				redact_path(value, tail);
			}
		}
		Value::Array(values) => {
			if *head == "*" {
				for value in values {
					redact_path(value, tail);
				}
			} else if let Ok(index) = head.parse::<usize>() {
				if let Some(value) = values.get_mut(index) {
					redact_path(value, tail);
				}
			}
		}
		_ => {}
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
