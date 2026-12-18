//! Bounded operator error emails with independent redaction and recursion suppression.

use super::{LogError, LogFuture, LogTransport};
use crate::mail::{Mail, MailAddress, MailMessage};
use futures_util::future::{BoxFuture, Shared};
use futures_util::FutureExt;
use regex::Regex;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

tokio::task_local! {static DELIVERING:bool;}
/// Reports delivery origin before the logger's asynchronous queue loses task-local context.
pub(crate) fn delivering() -> bool {
	DELIVERING.try_with(|value| *value).unwrap_or(false)
}
/// Explicit operator destination and bounded admission/delivery policy.
#[derive(Clone, Debug)]
pub struct EmailLogOptions {
	pub to: Vec<MailAddress>,
	pub subject_prefix: String,
	pub max_pending: usize,
	pub max_per_minute: usize,
	pub send_timeout: Duration,
	pub flush_timeout: Duration,
}
impl EmailLogOptions {
	/// Uses explicit recipients,100 pending sends,60/minute and bounded remote waits.
	pub fn new(to: Vec<MailAddress>) -> Self {
		Self {
			to,
			subject_prefix: "Application error".into(),
			max_pending: 100,
			max_per_minute: 60,
			send_timeout: Duration::from_secs(10),
			flush_timeout: Duration::from_secs(10),
		}
	}
}
/// Releases pending admission whether queued delivery succeeds, fails or is cancelled.
struct Pending(Arc<AtomicUsize>);
impl Drop for Pending {
	/// Returns capacity when the accepted message can no longer be delivered.
	fn drop(&mut self) {
		self.0.fetch_sub(1, Ordering::AcqRel);
	}
}
/// Ordered sends and explicit flush/shutdown barriers on the transport's owned worker.
enum Message {
	Send(MailMessage, Pending),
	Barrier(tokio::sync::oneshot::Sender<()>),
	Stop(tokio::sync::oneshot::Sender<()>),
}
type CloseResult = Shared<BoxFuture<'static, Result<(), LogError>>>;
/// Logger destination using the existing mail service without recursively emailing delivery errors.
pub struct EmailLogTransport {
	sender: Mutex<Option<tokio::sync::mpsc::Sender<Message>>>,
	task: Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
	pending: Arc<AtomicUsize>,
	window: Mutex<(Instant, usize)>,
	suppressed: AtomicU64,
	failures: Arc<AtomicU64>,
	options: EmailLogOptions,
	only_errors: bool,
	closing: Mutex<Option<CloseResult>>,
}
impl EmailLogTransport {
	/// Defers mail resolution until an admitted error/fatal record is actually delivered.
	pub fn new(
		options: EmailLogOptions,
		mail: impl Fn() -> Arc<Mail> + Send + Sync + 'static,
	) -> Result<Self, LogError> {
		Self::open(options, mail, true)
	}

	/// Uses the explicit route's severity filter for the configured application logger.
	pub(super) fn routed(
		options: EmailLogOptions,
		mail: impl Fn() -> Arc<Mail> + Send + Sync + 'static,
	) -> Result<Self, LogError> {
		Self::open(options, mail, false)
	}

	/// Starts one bounded, ordered mail delivery worker.
	fn open(
		options: EmailLogOptions,
		mail: impl Fn() -> Arc<Mail> + Send + Sync + 'static,
		only_errors: bool,
	) -> Result<Self, LogError> {
		if options.to.is_empty()
			|| options.subject_prefix.contains(['\r', '\n'])
			|| options.max_pending == 0
			|| options.max_pending > 10000
			|| options.max_per_minute == 0
			|| options.send_timeout.is_zero()
			|| options.flush_timeout.is_zero()
		{
			return Err(LogError(
				"invalid error-email transport configuration".into(),
			));
		}
		let (sender, mut receiver) = tokio::sync::mpsc::channel(options.max_pending);
		let failures = Arc::new(AtomicU64::new(0));
		let failed = failures.clone();
		let timeout = options.send_timeout;
		let runtime = tokio::runtime::Handle::try_current()
			.map_err(|_| LogError("error email transport requires an async runtime".into()))?;
		let task = runtime.spawn(async move {
			while let Some(message) = receiver.recv().await {
				match message {
					Message::Send(message, _pending) => {
						let outcome = DELIVERING
							.scope(true, async { tokio::time::timeout(timeout, mail().send(message)).await })
							.await;
						if !matches!(outcome, Ok(Ok(_))) {
							failed.fetch_add(1, Ordering::Relaxed);
							eprintln!("[logging] Error email delivery failed; original record remains in other configured destinations.");
						}
					}
					Message::Barrier(reply) => {
						let _ = reply.send(());
					}
					Message::Stop(reply) => {
						let _ = reply.send(());
						break;
					}
				}
			}
		});
		Ok(Self {
			sender: Mutex::new(Some(sender)),
			task: Arc::new(tokio::sync::Mutex::new(Some(task))),
			pending: Arc::new(AtomicUsize::new(0)),
			window: Mutex::new((Instant::now(), 0)),
			suppressed: AtomicU64::new(0),
			failures,
			options,
			only_errors,
			closing: Mutex::new(None),
		})
	}
	/// Returns admission suppressions without retaining any rejected error records.
	pub fn suppressed(&self) -> u64 {
		self.suppressed.load(Ordering::Relaxed)
	}
	/// Returns contained delivery failures without the provider's private diagnostics.
	pub fn failures(&self) -> u64 {
		self.failures.load(Ordering::Relaxed)
	}
	/// Produces an independently sanitized plain-text error email from complete JSON log data.
	fn format(&self, line: &str) -> Result<Option<MailMessage>, LogError> {
		let record: Value = serde_json::from_str(line)
			.map_err(|_| LogError("error email record is not valid JSON".into()))?;
		let error = record.get("level").is_some_and(|level| {
			level.as_u64().is_some_and(|level| level >= 50)
				|| level
					.as_str()
					.is_some_and(|level| matches!(level, "error" | "fatal"))
		});
		if self.only_errors && !error {
			return Ok(None);
		}
		let message = record
			.get("message")
			.or_else(|| record.get("msg"))
			.and_then(Value::as_str)
			.unwrap_or("Application error");
		let subject = redact_text(&format!("{}: {message}", self.options.subject_prefix))
			.replace(['\n', '\r'], " ");
		let body = format_body(&record)?;
		let text = truncate(&body, 64 * 1024);
		Ok(Some(MailMessage {
			to: self.options.to.clone(),
			subject: truncate(&subject, 200),
			html: Some(format!(
				"<pre style=\"white-space:pre-wrap\">{}</pre>",
				escape_html(&text)
			)),
			text: Some(text),
			..MailMessage::default()
		}))
	}
}

/// Includes primitive context and bounded exception causes while omitting nested request data.
fn format_body(record: &Value) -> Result<String, LogError> {
	use std::fmt::Write;

	let mut context = serde_json::Map::new();
	for object in [
		record.get("fields").and_then(Value::as_object),
		record.as_object(),
	]
	.into_iter()
	.flatten()
	{
		context.extend(
			object
				.iter()
				.filter(|(key, value)| *key != "err" && !value.is_array() && !value.is_object())
				.map(|(key, value)| (key.clone(), value.clone())),
		);
	}
	let mut text = format!(
		"Log context (JSON):\n{}",
		serde_json::to_string_pretty(&context)
			.map_err(|_| LogError("error email formatting failed".into()))?
	);
	let mut cause = record
		.get("err")
		.or_else(|| record.get("fields").and_then(|fields| fields.get("err")));
	if let Some(error) = cause.and_then(Value::as_str) {
		let _ = write!(text, "\n\nException: {error}");
	}
	for _ in 0..4 {
		let Some(error) = cause.and_then(Value::as_object) else {
			break;
		};
		let _ = write!(
			text,
			"\n\nException: {}\nMessage: {}\nStack trace:\n{}",
			error
				.get("type")
				.or_else(|| error.get("name"))
				.and_then(Value::as_str)
				.unwrap_or("Error"),
			error
				.get("message")
				.and_then(Value::as_str)
				.unwrap_or("Unavailable"),
			error
				.get("stack")
				.and_then(Value::as_str)
				.unwrap_or("Unavailable")
		);
		cause = error.get("cause");
	}
	Ok(redact_text(&text))
}

/// Escapes content for an inert preformatted HTML email.
fn escape_html(text: &str) -> String {
	text.replace('&', "&amp;")
		.replace('<', "&lt;")
		.replace('>', "&gt;")
		.replace('"', "&quot;")
		.replace('\'', "&#39;")
}
impl LogTransport for EmailLogTransport {
	/// Admits only errors/fatals within both pending and per-minute bounds.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async move {
			if delivering() {
				return Ok(());
			}
			let Some(message) = self.format(line)? else {
				return Ok(());
			};
			let sender = self
				.sender
				.lock()
				.expect("email log sender lock")
				.clone()
				.ok_or_else(|| LogError("error email transport is closed".into()))?;
			{
				let mut window = self.window.lock().expect("email log rate lock");
				if window.0.elapsed() >= Duration::from_secs(60) {
					*window = (Instant::now(), 0);
				}
				if window.1 >= self.options.max_per_minute
					|| self.pending.load(Ordering::Acquire) >= self.options.max_pending
				{
					self.suppressed.fetch_add(1, Ordering::Relaxed);
					return Ok(());
				}
				window.1 += 1;
				self.pending.fetch_add(1, Ordering::AcqRel);
			}
			let pending = Pending(self.pending.clone());
			if sender.try_send(Message::Send(message, pending)).is_err() {
				self.suppressed.fetch_add(1, Ordering::Relaxed);
			}
			Ok(())
		})
	}
	/// Drains accepted mail under a bounded wait, including messages appended during an earlier barrier.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			let sender = self
				.sender
				.lock()
				.expect("email log sender lock")
				.clone()
				.ok_or_else(|| LogError("error email transport is closed".into()))?;
			tokio::time::timeout(self.options.flush_timeout, async {
				loop {
					let (tx, rx) = tokio::sync::oneshot::channel();
					sender
						.send(Message::Barrier(tx))
						.await
						.map_err(|_| LogError("error email worker stopped".into()))?;
					rx.await
						.map_err(|_| LogError("error email worker stopped".into()))?;
					if self.pending.load(Ordering::Acquire) == 0 {
						return Ok(());
					}
				}
			})
			.await
			.map_err(|_| LogError("error email flush timed out".into()))?
		})
	}
	/// Shares one owned shutdown even when its first waiter is cancelled.
	fn close(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			let result = {
				let mut closing = self.closing.lock().expect("email log closing lock");
				if let Some(result) = closing.as_ref() {
					result.clone()
				} else {
					let (tx, rx) = tokio::sync::oneshot::channel();
					let result = async move {
						rx.await.unwrap_or_else(|_| {
							Err(LogError("error email shutdown stopped".into()))
						})
					}
					.boxed()
					.shared();
					*closing = Some(result.clone());
					let sender = self.sender.lock().expect("email log sender lock").take();
					let task = self.task.clone();
					let timeout = self.options.flush_timeout;
					tokio::spawn(async move {
						let result = tokio::time::timeout(timeout, async {
							if let Some(sender) = sender {
								let (tx, rx) = tokio::sync::oneshot::channel();
								sender
									.send(Message::Stop(tx))
									.await
									.map_err(|_| LogError("error email worker stopped".into()))?;
								rx.await
									.map_err(|_| LogError("error email worker stopped".into()))?;
							}
							Ok(())
						})
						.await
						.unwrap_or_else(|_| Err(LogError("error email shutdown timed out".into())));
						if let Some(task) = task.lock().await.take() {
							if !task.is_finished() {
								task.abort();
							}
							let _ = task.await;
						}
						let _ = tx.send(result);
					});
					result
				}
			};
			result.await
		})
	}
	/// Marks this destination so the root logger preserves delivery-origin recursion guards across its queue.
	fn skip_email_recursion(&self) -> bool {
		true
	}
}
/// Redacts credential-shaped strings separately from the logger's structured-field policy.
pub fn redact_text(text: &str) -> String {
	let mut text = text.to_owned();
	for (pattern, replacement) in [
		(
			r#"(?i)\b(?:Bearer|Basic)\s+[^\s\"',;]+"#,
			"[REDACTED authorization]",
		),
		(
			r"\b(?:sk-|sk_|rk_|ghp_|github_pat_)[A-Za-z0-9_-]+",
			"[REDACTED key]",
		),
		(
			r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+",
			"[REDACTED token]",
		),
		(
			r#"(?i)([\"']?(?:password|passwd|api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|authorization|token|secret)[\"']?\s*[:=]\s*)(?:\"[^\"\n]*\"|'[^'\n]*'|[^\s,;]+)"#,
			"$1[REDACTED]",
		),
		(
			r"(?im)((?:set-cookie|cookie)\s*:\s*)[^\r\n]+",
			"$1[REDACTED]",
		),
	] {
		text = Regex::new(pattern)
			.expect("static credential redaction pattern")
			.replace_all(&text, replacement)
			.into_owned();
	}
	Regex::new(r#"\b[a-z][a-z0-9+.-]*://[^\s<>\"']+"#)
		.expect("static URL redaction pattern")
		.replace_all(&text, |captures: &regex::Captures<'_>| {
			let raw = &captures[0];
			if let Ok(mut url) = url::Url::parse(raw) {
				let credentials = !url.username().is_empty() || url.password().is_some();
				if credentials {
					let _ = url.set_username("REDACTED");
					let _ = url.set_password(None);
				}
				if url.query().is_some() || url.fragment().is_some() {
					url.set_query(Some("[REDACTED parameters]"));
					url.set_fragment(None);
				}
				url.to_string()
			} else {
				"[REDACTED URL]".into()
			}
		})
		.into_owned()
}
/// Truncates operational text on a UTF-8 boundary without retaining extra provider payload data.
fn truncate(text: &str, max: usize) -> String {
	let mut end = text.len().min(max);
	while !text.is_char_boundary(end) {
		end -= 1;
	}
	text[..end].into()
}
