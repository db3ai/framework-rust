//! Application-owned cleanup that survives cancellation of any individual shutdown caller.

use futures_util::FutureExt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

type CleanupFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;
type Cleanup = Box<dyn FnOnce() -> CleanupFuture + Send>;

/// Failure returned when cleanup registration or application shutdown fails.
#[derive(Debug, Eq, PartialEq)]
pub enum ShutdownError {
	/// Shutdown has started and registration is closed.
	Closed,
	/// All registered cleanups ran, but one or more failed.
	Failures(Vec<String>),
}
impl std::fmt::Display for ShutdownError {
	/// Reports the category without exposing callback diagnostic data.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Closed => formatter.write_str("application is closed"),
			Self::Failures(errors) => {
				write!(formatter, "{} resources failed to close", errors.len())
			}
		}
	}
}
impl std::error::Error for ShutdownError {}

/// Owns reverse-order cleanup independently from the lifetime of a caller's close future.
///
/// Overlapping close calls wait for the same owned Tokio task. The first completed
/// observer reports aggregated failures once; later completed close calls return
/// success, preserving the existing idempotent API. Cancelling an observer does
/// not cancel cleanup or consume its unobserved failures.
#[derive(Default)]
pub struct Lifecycle {
	state: Arc<Mutex<State>>,
}
#[derive(Default)]
struct State {
	closed: bool,
	cleanup: Vec<Cleanup>,
	completion: Option<watch::Receiver<bool>>,
	failures: Vec<String>,
	reported: bool,
}

impl Lifecycle {
	/// Creates an open registry without spawning a task or opening a service.
	pub fn new() -> Self {
		Self::default()
	}
	/// Registers one cleanup only while admission remains open.
	pub fn on_close<F, Fut>(&self, cleanup: F) -> Result<(), ShutdownError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<(), String>> + Send + 'static,
	{
		self.on_close_before_publish(cleanup, || {})
	}
	/// Atomically admits an owned cleanup before publishing its service to other callers.
	///
	/// The publication callback is framework-owned, synchronous and must not resolve
	/// services or reenter this registry. Keeping it inside the admission lock makes
	/// successful service publication precede shutdown and rejects late provision.
	pub(crate) fn on_close_before_publish<F, Fut, P>(
		&self,
		cleanup: F,
		publish: P,
	) -> Result<(), ShutdownError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<(), String>> + Send + 'static,
		P: FnOnce(),
	{
		let mut state = self.state.lock().expect("lifecycle lock poisoned");
		if state.closed {
			return Err(ShutdownError::Closed);
		}
		state.cleanup.push(Box::new(move || Box::pin(cleanup())));
		publish();
		Ok(())
	}
	/// Starts owned shutdown once and waits for completion without owning or cancelling its execution.
	pub async fn close(&self) -> Result<(), ShutdownError> {
		let mut completion = {
			let mut state = self.state.lock().expect("lifecycle lock poisoned");
			if let Some(completion) = &state.completion {
				completion.clone()
			} else {
				state.closed = true;
				let cleanup = std::mem::take(&mut state.cleanup);
				let (sender, receiver) = watch::channel(false);
				state.completion = Some(receiver.clone());
				let shared = Arc::clone(&self.state);
				tokio::spawn(async move {
					let mut failures = Vec::new();
					for callback in cleanup.into_iter().rev() {
						match std::panic::AssertUnwindSafe(async move { callback().await })
							.catch_unwind()
							.await
						{
							Ok(Ok(())) => {}
							Ok(Err(error)) => failures.push(error),
							Err(_) => failures.push("resource cleanup panicked".into()),
						}
					}
					shared.lock().expect("lifecycle lock poisoned").failures = failures;
					sender.send_replace(true);
				});
				receiver
			}
		};
		while !*completion.borrow_and_update() {
			if completion.changed().await.is_err() {
				let mut state = self.state.lock().expect("lifecycle lock poisoned");
				if !state.reported {
					state
						.failures
						.push("resource shutdown task stopped before completion".into());
				}
				break;
			}
		}
		let mut state = self.state.lock().expect("lifecycle lock poisoned");
		if state.reported {
			return Ok(());
		}
		state.reported = true;
		let failures = std::mem::take(&mut state.failures);
		if failures.is_empty() {
			Ok(())
		} else {
			Err(ShutdownError::Failures(failures))
		}
	}
}

#[cfg(test)]
#[path = "tests/lifecycle.rs"]
mod tests;
