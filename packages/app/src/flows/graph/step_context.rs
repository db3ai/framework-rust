//! The app-owned identity, cancellation and logging of a running block.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use super::GraphRunError;
use crate::queue::Cancellation;

type LogFuture = Pin<Box<dyn Future<Output = Result<(), GraphRunError>> + Send>>;
type Logger = Arc<dyn Fn(GraphLogLevel, String, Option<Value>) -> LogFuture + Send + Sync>;

/// The shared severity vocabulary for application-authored workflow log events.
#[derive(Clone, Copy, Debug)]
pub enum GraphLogLevel {
	Debug,
	Info,
	Warning,
	Error,
}

impl GraphLogLevel {
	/// Returns the published timeline severity.
	pub(super) fn as_str(self) -> &'static str {
		match self {
			Self::Debug => "debug",
			Self::Info => "info",
			Self::Warning => "warning",
			Self::Error => "error",
		}
	}
}

/// Identifies the active graph step and carries its cooperative cancellation signal.
#[derive(Clone)]
pub struct GraphStepContext {
	pub run_id: Option<String>,
	pub step_name: String,
	pub cancellation: Cancellation,
	log: Option<Logger>,
}

impl GraphStepContext {
	/// Creates a context for a local preview without a durable timeline.
	pub(super) fn preview(step_name: &str) -> Self {
		Self {
			run_id: None,
			step_name: step_name.into(),
			cancellation: Cancellation::default(),
			log: None,
		}
	}

	/// Binds the worker-owned identity and fenced event writer to one callback.
	pub(super) fn durable<F, Fut>(
		run_id: String,
		step_name: String,
		cancellation: Cancellation,
		write: F,
	) -> Self
	where
		F: Fn(GraphLogLevel, String, Option<Value>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), GraphRunError>> + Send + 'static,
	{
		Self {
			run_id: Some(run_id),
			step_name,
			cancellation,
			log: Some(Arc::new(move |level, message, data| {
				Box::pin(write(level, message, data))
			})),
		}
	}

	/// Appends application-approved diagnostics to the current attempt's timeline.
	/// A preview uses the same API without storing events.
	pub async fn log(
		&self,
		level: GraphLogLevel,
		message: impl Into<String>,
		data: Option<Value>,
	) -> Result<(), GraphRunError> {
		if self.cancellation.is_cancelled() {
			return Err(GraphRunError::Failed);
		}
		if let Some(log) = &self.log {
			log(level, message.into(), data).await?;
		}
		Ok(())
	}
}
