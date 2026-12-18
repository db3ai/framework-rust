//! Bounded best-effort development event delivery with explicit lifecycle ownership.
use futures_util::future::{BoxFuture, Shared};
use futures_util::FutureExt;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Development endpoint, admission and batching configuration.
#[derive(Clone)]
pub struct DispatcherOptions {
	pub url: String,
	pub headers: BTreeMap<String, String>,
	pub batch_size: usize,
	pub max_pending: usize,
	pub flush_interval: Duration,
	pub retry_after: Duration,
	pub request_timeout: Duration,
	pub close_timeout: Duration,
}
impl Default for DispatcherOptions {
	/// Uses explicit local development defaults without enabling the dispatcher automatically.
	fn default() -> Self {
		Self {
			url: events_url(&BTreeMap::new()),
			headers: BTreeMap::new(),
			batch_size: 25,
			max_pending: 1000,
			flush_interval: Duration::from_millis(100),
			retry_after: Duration::from_secs(1),
			request_timeout: Duration::from_secs(1),
			close_timeout: Duration::from_secs(5),
		}
	}
}
/// Safe dispatcher construction failure without endpoint credentials or event data.
#[derive(Clone, Debug)]
pub struct DevtoolsError(pub &'static str);
impl std::fmt::Display for DevtoolsError {
	/// Exposes only validated static operational explanations.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(self.0)
	}
}
impl std::error::Error for DevtoolsError {}
/// Shared bounded pending state; delivery never keeps its mutex across network I/O.
struct Pending {
	events: VecDeque<Value>,
	first_arrival: Option<Instant>,
	disabled_until: Option<Instant>,
}
/// Runtime state retained by an owned shutdown independently of public close callers.
struct DispatcherState {
	options: DispatcherOptions,
	client: reqwest::Client,
	pending: Mutex<Pending>,
	delivery: tokio::sync::Mutex<()>,
	wake: Arc<tokio::sync::Notify>,
	closed: AtomicBool,
	dropped: AtomicU64,
	failures: AtomicU64,
	task: Mutex<Option<tokio::task::JoinHandle<()>>>,
	cancel: tokio::sync::watch::Sender<bool>,
}
/// Shared completion of the single owned, bounded shutdown operation.
type CloseCompletion = Shared<BoxFuture<'static, ()>>;
/// Process-local asynchronous event dispatcher with one ordered HTTP lane.
pub struct HttpEventDispatcher {
	state: Arc<DispatcherState>,
	closing: Mutex<Option<CloseCompletion>>,
}
impl HttpEventDispatcher {
	/// Constructs an explicitly enabled destination with validated bounded options.
	pub fn new(options: DispatcherOptions) -> Result<Arc<Self>, DevtoolsError> {
		let url = reqwest::Url::parse(&options.url)
			.map_err(|_| DevtoolsError("invalid devtools endpoint"))?;
		if !matches!(url.scheme(), "http" | "https")
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| options.batch_size == 0
			|| options.max_pending == 0
			|| options.max_pending > 100000
			|| options.batch_size > options.max_pending
			|| options.flush_interval.is_zero()
			|| options.request_timeout.is_zero()
			|| options.close_timeout.is_zero()
		{
			return Err(DevtoolsError("invalid devtools limits or endpoint"));
		}
		let client = reqwest::Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.timeout(options.request_timeout)
			.build()
			.map_err(|_| DevtoolsError("devtools HTTP client initialization failed"))?;
		let runtime = tokio::runtime::Handle::try_current()
			.map_err(|_| DevtoolsError("devtools requires an asynchronous runtime"))?;
		let state = Arc::new(DispatcherState {
			options,
			client,
			pending: Mutex::new(Pending {
				events: VecDeque::new(),
				first_arrival: None,
				disabled_until: None,
			}),
			delivery: tokio::sync::Mutex::new(()),
			wake: Arc::new(tokio::sync::Notify::new()),
			closed: AtomicBool::new(false),
			dropped: AtomicU64::new(0),
			failures: AtomicU64::new(0),
			task: Mutex::new(None),
			cancel: tokio::sync::watch::channel(false).0,
		});
		let weak = Arc::downgrade(&state);
		let task = runtime.spawn(async move {
			loop {
				let Some(owner) = weak.upgrade() else {
					break;
				};
				if owner.closed.load(Ordering::Acquire) {
					break;
				}
				let wake = Arc::clone(&owner.wake);
				let delay = owner.delivery_delay();
				if delay.is_some_and(|delay| delay.is_zero()) {
					let _ = owner.flush_next(false).await;
					continue;
				}
				drop(owner);
				match delay {
					Some(delay) => tokio::select! {
						_ = wake.notified() => {},
						_ = tokio::time::sleep(delay) => {},
					},
					None => wake.notified().await,
				}
			}
		});
		*state.task.lock().expect("devtools task lock") = Some(task);
		Ok(Arc::new(Self {
			state,
			closing: Mutex::new(None),
		}))
	}
	/// Accepts one bounded event without awaiting delivery, evicting the oldest on overflow.
	pub fn dispatch(&self, event: Value) -> bool {
		if self.state.closed.load(Ordering::Acquire)
			|| !event.is_object()
			|| event.to_string().len() > 65536
		{
			return false;
		}
		let mut pending = self.state.pending.lock().expect("devtools pending lock");
		if self.state.closed.load(Ordering::Acquire) {
			return false;
		}
		let first = pending.events.is_empty();
		if first {
			pending.first_arrival = Some(Instant::now());
		}
		pending.events.push_back(event);
		while pending.events.len() > self.state.options.max_pending {
			pending.events.pop_front();
			self.state.dropped.fetch_add(1, Ordering::Relaxed);
		}
		if first || pending.events.len() >= self.state.options.batch_size {
			self.state.wake.notify_one();
		}
		true
	}
	/// Reports events evicted by bounded memory admission.
	pub fn dropped(&self) -> u64 {
		self.state.dropped.load(Ordering::Relaxed)
	}
	/// Reports failed discarded delivery batches without retaining private response bodies.
	pub fn failures(&self) -> u64 {
		self.state.failures.load(Ordering::Relaxed)
	}
	/// Delivers the next batch when backoff permits, containing all provider failures.
	pub async fn flush(&self) -> bool {
		self.state.flush_next(false).await
	}
	/// Shares one owned, bounded shutdown; cancellation of a waiter never cancels the drain.
	pub async fn close(&self) {
		let completion = {
			let mut closing = self.closing.lock().expect("devtools closing lock");
			if let Some(completion) = closing.as_ref() {
				completion.clone()
			} else {
				self.state.closed.store(true, Ordering::Release);
				let (tx, rx) = tokio::sync::oneshot::channel();
				let completion = async move {
					let _ = rx.await;
				}
				.boxed()
				.shared();
				*closing = Some(completion.clone());
				let state = self.state.clone();
				let task = state.task.lock().expect("devtools task lock").take();
				state.wake.notify_one();
				tokio::spawn(async move {
					state.shutdown(task).await;
					let _ = tx.send(());
				});
				completion
			}
		};
		completion.await;
	}
}
impl Drop for HttpEventDispatcher {
	/// Cancels only this dispatcher's timer/request worker when its final public owner disappears.
	fn drop(&mut self) {
		self.state.closed.store(true, Ordering::Release);
		if let Some(task) = self.state.task.lock().expect("devtools task lock").take() {
			self.state.cancel.send_replace(true);
			task.abort();
		}
	}
}
impl DispatcherState {
	/// Schedules one delay for pending work and leaves an empty dispatcher asleep.
	fn delivery_delay(&self) -> Option<Duration> {
		let pending = self.pending.lock().expect("devtools pending lock");
		let first = pending.first_arrival?;
		let now = Instant::now();
		let batch_at = if pending.events.len() >= self.options.batch_size {
			now
		} else {
			first.checked_add(self.options.flush_interval).unwrap_or(now)
		};
		let next = pending.disabled_until.map_or(batch_at, |retry| batch_at.max(retry));
		Some(next.saturating_duration_since(now))
	}

	/// Serializes attempts and removes each batch before delivery, preserving best-effort semantics.
	async fn flush_next(&self, ignore_backoff: bool) -> bool {
		let _delivery = self.delivery.lock().await;
		self.send_next(ignore_backoff).await
	}
	/// Sends a batch while its caller owns the delivery lane, observing shutdown cancellation.
	async fn send_next(&self, ignore_backoff: bool) -> bool {
		let mut cancellation = self.cancel.subscribe();
		let batch = {
			let mut pending = self.pending.lock().expect("devtools pending lock");
			if pending.events.is_empty() {
				return true;
			}
			if *cancellation.borrow() {
				return false;
			}
			if !ignore_backoff
				&& pending
					.disabled_until
					.is_some_and(|deadline| deadline > Instant::now())
			{
				return false;
			}
			let count = pending.events.len().min(self.options.batch_size);
			let batch = pending.events.drain(..count).collect::<Vec<_>>();
			pending.first_arrival = (!pending.events.is_empty()).then(Instant::now);
			batch
		};
		let mut request = self
			.client
			.post(&self.options.url)
			.json(&json!({"events":batch}));
		for (name, value) in &self.options.headers {
			request = request.header(name, value);
		}
		let accepted = tokio::select! {
			_ = cancellation.wait_for(|cancelled| *cancelled) => false,
			response = request.send() => response.is_ok_and(|response| response.status().is_success()),
		};
		if !accepted {
			self.failures.fetch_add(1, Ordering::Relaxed);
			self.pending
				.lock()
				.expect("devtools pending lock")
				.disabled_until = Instant::now().checked_add(self.options.retry_after);
		}
		accepted
	}
	/// Waits for accepted work, then cancels active requests and clears leftovers at the total deadline.
	async fn shutdown(&self, mut worker: Option<tokio::task::JoinHandle<()>>) {
		let drain = async {
			if let Some(task) = worker.as_mut() {
				let _ = task.await;
			}
			worker.take();
			let _delivery = self.delivery.lock().await;
			loop {
				if self
					.pending
					.lock()
					.expect("devtools pending lock")
					.events
					.is_empty()
				{
					break;
				}
				if !self.send_next(true).await {
					break;
				}
			}
		};
		let _ = tokio::time::timeout(self.options.close_timeout, drain).await;
		self.cancel.send_replace(true);
		self.pending
			.lock()
			.expect("devtools pending lock")
			.events
			.clear();
		if let Some(task) = worker {
			task.abort();
			let _ = task.await;
		}
	}
}
/// Resolves development ingestion configuration without silently enabling any transport.
pub fn events_url(environment: &BTreeMap<String, String>) -> String {
	environment
		.get("PLATFORM_DEVTOOLS_EVENTS_URL")
		.cloned()
		.unwrap_or_else(|| {
			format!(
				"http://{}:{}/api/events",
				environment
					.get("PLATFORM_DEVTOOLS_HOST")
					.map(String::as_str)
					.unwrap_or("127.0.0.1"),
				environment
					.get("PLATFORM_DEVTOOLS_API_PORT")
					.map(String::as_str)
					.unwrap_or("9998")
			)
		})
}
/// Selects interactive development environments while explicitly excluding test runs.
pub fn interactive(environment: &str) -> bool {
	matches!(
		environment.trim().to_lowercase().as_str(),
		"development" | "dev" | "local"
	)
}
#[cfg(test)]
mod tests;
