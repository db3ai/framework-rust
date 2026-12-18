//! Concurrent, deadline-bounded and public-safe application health checks.

use std::collections::BTreeMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use futures_util::FutureExt;
use serde::Serialize;

/// Public component health, ordered by operational severity.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
	Healthy,
	Degraded(String),
	Unhealthy(String),
}
/// One timed component result containing only public-safe information.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CheckResult {
	pub status: Status,
	pub duration_ms: u128,
}
/// Aggregate health snapshot, independent of an HTTP adapter.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Report {
	pub service: String,
	pub timestamp: String,
	pub components: BTreeMap<String, Status>,
	pub checks: BTreeMap<String, CheckResult>,
}
impl Report {
	/// Accepts healthy and degraded processes while rejecting unhealthy components.
	pub fn healthy(&self) -> bool {
		!self
			.components
			.values()
			.any(|status| matches!(status, Status::Unhealthy(_)))
	}
	/// Serializes the canonical TypeScript-compatible public health response.
	pub fn to_json(&self) -> serde_json::Value {
		let checks = self.checks.iter().map(|(name, check)| {
			let (status, message) = match &check.status {
				Status::Healthy => ("ok", None),
				Status::Degraded(message) => ("degraded", Some(message)),
				Status::Unhealthy(message) => ("unhealthy", Some(message)),
			};
			let mut result = serde_json::json!({"status": status, "durationMs": check.duration_ms});
			if let Some(message) = message.filter(|message| !message.is_empty()) {
				result["message"] = serde_json::json!(message);
			}
			(name, result)
		}).collect::<BTreeMap<_, _>>();
		serde_json::json!({
			"status": self.status(),
			"service": self.service,
			"timestamp": self.timestamp,
			"checks": checks,
		})
	}
	/// Returns the canonical aggregate status spelling.
	pub fn status(&self) -> &'static str {
		if !self.healthy() {
			"unhealthy"
		} else if self
			.components
			.values()
			.any(|status| matches!(status, Status::Degraded(_)))
		{
			"degraded"
		} else {
			"ok"
		}
	}
}
type CheckFuture = Pin<Box<dyn Future<Output = Result<Status, String>> + Send>>;
type Check = Arc<dyn Fn() -> CheckFuture + Send + Sync>;
/// Owned health registry with an unremovable application check.
pub struct Health {
	checks: Mutex<BTreeMap<String, Check>>,
	service: String,
	timeout: Duration,
}
impl Default for Health {
	/// Provides the built-in application check and three-second component deadlines.
	fn default() -> Self {
		Self::with_options("application", Duration::from_secs(3))
			.expect("valid default health options")
	}
}
impl Health {
	/// Creates the default application health registry.
	pub fn new() -> Self {
		Self::default()
	}
	/// Configures public identity and a positive per-check deadline.
	pub fn with_options(service: impl Into<String>, timeout: Duration) -> Result<Self, String> {
		if timeout.is_zero() {
			return Err("health timeout must be positive".into());
		}
		let service = service.into().trim().to_owned();
		let registry = Self {
			checks: Mutex::new(BTreeMap::new()),
			service: if service.is_empty() { "application".into() } else { service },
			timeout,
		};
		registry.register("application", || Ok(()))?;
		Ok(registry)
	}
	/// Registers a synchronous check, containing its private failure message.
	pub fn register<F>(&self, name: impl Into<String>, check: F) -> Result<(), String>
	where
		F: Fn() -> Result<(), String> + Send + Sync + 'static,
	{
		self.register_async(name, move || {
			let result = check();
			async move { result.map(|_| Status::Healthy) }
		})
	}
	/// Registers a bounded asynchronous check returning explicit public component status.
	pub fn register_async<F, Fut>(&self, name: impl Into<String>, check: F) -> Result<(), String>
	where
		F: Fn() -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Status, String>> + Send + 'static,
	{
		let name = name.into().trim().to_owned();
		if name.is_empty() {
			return Err("health check name cannot be empty".into());
		}
		self.checks
			.lock()
			.expect("health registry lock")
			.insert(name, Arc::new(move || Box::pin(check())));
		Ok(())
	}
	/// Removes an optional component, retaining the framework application check.
	pub fn remove(&self, name: &str) -> bool {
		let name = name.trim();
		name != "application"
			&& self
				.checks
				.lock()
				.expect("health registry lock")
				.remove(name)
				.is_some()
	}
	/// Runs a stable check snapshot concurrently and contains panics, failures and timeouts.
	pub async fn report(&self) -> Report {
		let checks: Vec<_> = self
			.checks
			.lock()
			.expect("health registry lock")
			.iter()
			.map(|(name, check)| (name.clone(), Arc::clone(check)))
			.collect();
		let entries = join_all(checks.into_iter().map(|(name, check)| async move {
			let started = Instant::now();
			let result = tokio::time::timeout(
				self.timeout,
				AssertUnwindSafe(async move { check().await }).catch_unwind(),
			)
			.await;
			let status = match result {
				Ok(Ok(Ok(status))) => status,
				_ => Status::Unhealthy("Health check failed.".into()),
			};
			(
				name,
				CheckResult {
					status,
					duration_ms: started.elapsed().as_millis(),
				},
			)
		}))
		.await;
		Report {
			service: self.service.clone(),
			timestamp: chrono::Utc::now().to_rfc3339(),
			components: entries
				.iter()
				.map(|(name, result)| (name.clone(), result.status.clone()))
				.collect(),
			checks: entries.into_iter().collect(),
		}
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
