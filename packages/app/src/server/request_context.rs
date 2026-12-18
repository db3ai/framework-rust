//! Application-owned values for HTTP handlers and their deferred response bodies.

use std::any::Any;
use std::error::Error;
use std::future::Future;
use std::sync::Arc;

use super::request_memo::{RequestMemo, Values};

tokio::task_local! {
	static SCOPES: Arc<Frame>;
}

/// A failure shared by callers waiting on the same request lookup.
pub type RequestLoadError = Arc<dyn Error + Send + Sync>;

/// Initial values copied into each request scope when it starts.
#[derive(Clone, Default)]
pub struct RequestValues {
	values: Values,
}

impl RequestValues {
	/// Adds or replaces the value of this type and key in the request defaults.
	pub fn set<T: Any + Send + Sync>(&mut self, key: impl Into<String>, value: T) {
		self.values.set(key.into(), value);
	}
}

struct Frame {
	owner: Arc<()>,
	memo: Arc<RequestMemo>,
	parent: Option<Arc<Frame>>,
}

/// A response stream retaining its own application's request values across polls.
pub struct ScopedStream<S> {
	stream: std::pin::Pin<Box<S>>,
	frame: Arc<Frame>,
}

impl<S: futures_util::Stream> futures_util::Stream for ScopedStream<S> {
	type Item = S::Item;

	/// Polls only under the captured request, sharing mutations with its handler.
	fn poll_next(
		self: std::pin::Pin<&mut Self>,
		context: &mut std::task::Context<'_>,
	) -> std::task::Poll<Option<Self::Item>> {
		let this = self.get_mut();
		SCOPES.sync_scope(this.frame.clone(), || {
			this.stream.as_mut().poll_next(context)
		})
	}
}

/// Isolates typed values by application and asynchronous request scope.
#[derive(Default)]
pub struct RequestContext {
	owner: Arc<()>,
}

impl RequestContext {
	/// Creates a context handle for one application.
	pub fn new() -> Self {
		Self::default()
	}

	/// Runs a future inside a fresh, empty request value scope.
	pub async fn run<F: Future>(&self, future: F) -> F::Output {
		self.run_with(&RequestValues::default(), future).await
	}

	/// Runs a future with a snapshot of defaults, restoring the previous scope on exit.
	pub async fn run_with<F: Future>(&self, values: &RequestValues, future: F) -> F::Output {
		let frame = Arc::new(Frame {
			owner: self.owner.clone(),
			memo: Arc::new(RequestMemo::with_values(values.values.clone())),
			parent: SCOPES.try_with(Arc::clone).ok(),
		});
		SCOPES.scope(frame, future).await
	}

	/// Captures the request for deferred work and excludes the consumer's ambient values.
	pub fn bind_stream<S: futures_util::Stream>(&self, stream: S) -> ScopedStream<S> {
		ScopedStream {
			stream: Box::pin(stream),
			frame: Arc::new(Frame {
				owner: self.owner.clone(),
				memo: self.memo().unwrap_or_default(),
				parent: None,
			}),
		}
	}

	/// Returns whether the current task is inside a scope for this application.
	pub fn active(&self) -> bool {
		self.memo().is_some()
	}

	/// Gets the completed value of this type and key from the active scope.
	/// Use `remember` to join an in-progress lookup.
	pub fn get<T: Any + Send + Sync>(&self, key: &str) -> Option<Arc<T>> {
		self.memo()?.get(key)
	}

	/// Reports whether the typed key has a stored value or a lookup in progress.
	pub fn has<T: Any + Send + Sync>(&self, key: &str) -> bool {
		self.memo().is_some_and(|memo| memo.has::<T>(key))
	}

	/// Stores a typed value, replacing any pending lookup for subsequent callers.
	pub fn set<T: Any + Send + Sync>(
		&self,
		key: impl Into<String>,
		value: T,
	) -> Result<Arc<T>, &'static str> {
		let memo = self.memo().ok_or("no active request context")?;
		Ok(memo.set(key.into(), value))
	}

	/// Removes a typed key, including a pending lookup, from subsequent reads.
	pub fn delete<T: Any + Send + Sync>(&self, key: &str) -> bool {
		self.memo().is_some_and(|memo| memo.delete::<T>(key))
	}

	/// Shares a result or its in-progress lookup within this request.
	///
	/// A failed lookup is evicted so the next caller can retry. With no active scope
	/// the loader runs directly. Use a stable key and type for each logical lookup.
	pub async fn remember<T, E, F, Fut>(
		&self,
		key: &str,
		load: F,
	) -> Result<Arc<T>, RequestLoadError>
	where
		T: Any + Send + Sync,
		E: Error + Send + Sync + 'static,
		F: FnOnce() -> Fut,
		Fut: Future<Output = Result<T, E>>,
	{
		match self.memo() {
			Some(memo) => memo.remember(key, load).await,
			None => load()
				.await
				.map(Arc::new)
				.map_err(|error| Arc::new(error) as RequestLoadError),
		}
	}

	/// Finds the innermost value store belonging to this application.
	fn memo(&self) -> Option<Arc<RequestMemo>> {
		SCOPES
			.try_with(|frame| {
				let mut current = Some(frame.as_ref());
				while let Some(candidate) = current {
					if Arc::ptr_eq(&candidate.owner, &self.owner) {
						return Some(candidate.memo.clone());
					}
					current = candidate.parent.as_deref();
				}
				None
			})
			.ok()
			.flatten()
	}
}

#[cfg(test)]
#[path = "tests/request_context.rs"]
mod tests;
