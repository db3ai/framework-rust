//! Bounded, connection-owned completed query events and task-local attribution.

use std::{
	collections::{BTreeMap, VecDeque},
	future::Future,
	sync::{Arc, Mutex},
	time::Instant,
};

use chrono::{SecondsFormat, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::devtools::{events_url, interactive, DispatcherOptions, HttpEventDispatcher};

tokio::task_local! {
	static CATEGORY: String;
}

/// Attributes SQL performed by this future without affecting concurrent requests.
pub async fn with_query_monitor_category<F: Future>(
	category: impl Into<String>,
	operation: F,
) -> F::Output {
	CATEGORY.scope(category.into(), operation).await
}

/// One completed query in the shared db3 Devtools event format.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryEvent {
	#[serde(rename = "type")]
	pub kind: &'static str,
	pub id: String,
	pub source: String,
	pub timestamp: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub category: Option<String>,
	pub sql: String,
	pub duration_ms: f64,
	pub status: &'static str,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub bindings: Option<Vec<Value>>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub error_message: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub transaction_id: Option<String>,
}

/// Local subscriber or best-effort event sink for completed query observations.
pub type QueryListener = Arc<dyn Fn(QueryEvent) + Send + Sync>;

/// Controls retention, duration threshold and explicit capture of debug bindings.
pub struct QueryMonitorOptions {
	pub source: String,
	pub max_entries: usize,
	pub slow_ms: f64,
	pub include_bindings: bool,
	pub dispatch: Option<QueryListener>,
}

impl Default for QueryMonitorOptions {
	/// Defaults to a local, bounded trace without binding values.
	fn default() -> Self {
		Self {
			source: "app".into(),
			max_entries: 500,
			slow_ms: 0.0,
			include_bindings: false,
			dispatch: None,
		}
	}
}

/// Completed queries and subscribers owned by one monitored database handle.
pub struct QueryMonitor {
	options: QueryMonitorOptions,
	dispatcher: Option<Arc<HttpEventDispatcher>>,
	state: Mutex<MonitorState>,
}

#[derive(Default)]
struct MonitorState {
	events: VecDeque<QueryEvent>,
	listeners: BTreeMap<u64, QueryListener>,
	sequence: u64,
}

impl QueryMonitor {
	/// Creates a monitor without any global logger or database driver registration.
	pub fn new(mut options: QueryMonitorOptions) -> Arc<Self> {
		let defaults = QueryMonitorOptions::default();
		if options.source.is_empty() {
			options.source = defaults.source;
		}
		if options.max_entries == 0 {
			options.max_entries = defaults.max_entries;
		}
		if !options.slow_ms.is_finite() || options.slow_ms < 0.0 {
			options.slow_ms = 0.0;
		}
		Arc::new(Self {
			options,
			dispatcher: None,
			state: Mutex::new(MonitorState::default()),
		})
	}

	/// Returns an independent, oldest-first copy of the bounded buffer.
	pub fn recent(&self) -> Vec<QueryEvent> {
		self.state
			.lock()
			.expect("query monitor state")
			.events
			.iter()
			.cloned()
			.collect()
	}

	/// Clears completed events while retaining subscriptions.
	pub fn clear(&self) {
		self.state
			.lock()
			.expect("query monitor state")
			.events
			.clear();
	}

	/// Indicates when the application should allocate developer-visible binding values.
	pub fn includes_bindings(&self) -> bool {
		self.options.include_bindings
	}

	/// Supplies a listener whose returned handle owns its subscription.
	pub fn subscribe(self: &Arc<Self>, listener: QueryListener) -> QuerySubscription {
		let mut state = self.state.lock().expect("query monitor state");
		state.sequence += 1;
		let id = state.sequence;
		state.listeners.insert(id, listener);
		QuerySubscription {
			monitor: Arc::downgrade(self),
			id,
		}
	}

	/// Starts observation at execution and copies the current category, SQL and permitted values.
	pub(super) fn begin(
		self: &Arc<Self>,
		sql: &str,
		transaction_id: Option<&str>,
		bindings: Option<Vec<Value>>,
	) -> QueryObservation {
		QueryObservation {
			monitor: Arc::clone(self),
			start: Instant::now(),
			sql: sql.into(),
			category: CATEGORY.try_with(Clone::clone).ok(),
			transaction_id: transaction_id.map(str::to_owned),
			bindings: bindings.filter(|_| self.options.include_bindings),
		}
	}

	/// Drains an owned event sink after the database pool stops serving queries.
	pub(super) async fn close(&self) {
		if let Some(dispatcher) = &self.dispatcher {
			dispatcher.close().await;
		}
	}
}

/// Removes its callback when dropped, even if the monitor has already closed.
pub struct QuerySubscription {
	monitor: std::sync::Weak<QueryMonitor>,
	id: u64,
}

impl Drop for QuerySubscription {
	/// Releases the listener independently of the database's lifecycle.
	fn drop(&mut self) {
		if let Some(monitor) = self.monitor.upgrade() {
			monitor
				.state
				.lock()
				.expect("query monitor state")
				.listeners
				.remove(&self.id);
		}
	}
}

/// Execution metadata private to an in-flight query or result stream.
pub(super) struct QueryObservation {
	monitor: Arc<QueryMonitor>,
	start: Instant,
	sql: String,
	category: Option<String>,
	transaction_id: Option<String>,
	bindings: Option<Vec<Value>>,
}

impl QueryObservation {
	/// Retains a completed result at the configured threshold and publishes it outside the buffer lock.
	pub(super) fn finish(self, error: Option<&sqlx::Error>) {
		let duration_ms = (self.start.elapsed().as_secs_f64() * 10_000.0).round() / 10.0;
		if duration_ms < self.monitor.options.slow_ms {
			return;
		}
		let event = QueryEvent {
			kind: "db.query",
			id: ulid::Ulid::new().to_string(),
			source: self.monitor.options.source.clone(),
			timestamp: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
			category: self.category,
			sql: self.sql,
			duration_ms,
			bindings: self.bindings,
			status: if error.is_some() { "error" } else { "ok" },
			error_message: error.map(query_error),
			transaction_id: self.transaction_id,
		};
		let listeners = {
			let mut state = self.monitor.state.lock().expect("query monitor state");
			state.events.push_back(event.clone());
			if state.events.len() > self.monitor.options.max_entries {
				state.events.pop_front();
			}
			state.listeners.values().cloned().collect::<Vec<_>>()
		};
		for listener in listeners.iter().chain(&self.monitor.options.dispatch) {
			let event = event.clone();
			let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(event)));
		}
		if let Some(dispatcher) = &self.monitor.dispatcher {
			if let Ok(event) = serde_json::to_value(event) {
				dispatcher.dispatch(event);
			}
		}
	}
}

/// Includes the database code while avoiding server messages that may echo literal values.
fn query_error(error: &sqlx::Error) -> String {
	error
		.as_database_error()
		.and_then(|error| error.code())
		.map_or_else(
			|| "database query failed".into(),
			|code| format!("MariaDB rejected the query ({code})"),
		)
}

/// Reads the shared environment defaults without opening a transport.
pub fn query_monitor_options(
	environment: &BTreeMap<String, String>,
) -> Option<QueryMonitorOptions> {
	let setting = |name: &str| environment.get(name).map_or("", String::as_str).trim();
	let env = setting("NODE_ENV");
	let local = interactive(env);
	let mode = match setting("PLATFORM_QUERY_MONITOR")
		.to_ascii_lowercase()
		.as_str()
	{
		"off" | "false" | "0" => return None,
		"full" => "full",
		"slow" => "slow",
		"dev" | "on" | "true" | "1" => "dev",
		_ if local => "dev",
		_ => return None,
	};
	let source = ["PLATFORM_QUERY_MONITOR_SOURCE", "npm_package_name"]
		.into_iter()
		.map(setting)
		.find(|value| !value.is_empty())
		.unwrap_or("app");
	let include_bindings = match setting("PLATFORM_QUERY_MONITOR_BINDINGS")
		.to_ascii_lowercase()
		.as_str()
	{
		"on" | "true" | "1" | "yes" => true,
		"off" | "false" | "0" | "no" => false,
		_ => mode == "full" || mode == "dev" && (local || env.eq_ignore_ascii_case("test")),
	};
	Some(QueryMonitorOptions {
		source: source.into(),
		max_entries: setting("PLATFORM_QUERY_MONITOR_MAX")
			.parse()
			.ok()
			.filter(|limit| *limit > 0)
			.unwrap_or(500),
		slow_ms: setting("PLATFORM_QUERY_MONITOR_SLOW_MS")
			.parse::<f64>()
			.ok()
			.filter(|value| value.is_finite())
			.unwrap_or(if mode == "slow" { 100.0 } else { 0.0 })
			.max(0.0),
		include_bindings,
		dispatch: None,
	})
}

/// Starts the environment-selected monitor with the reusable Devtools sender.
pub(super) fn monitor_from_environment() -> Option<Arc<QueryMonitor>> {
	let environment = std::env::vars().collect::<BTreeMap<_, _>>();
	let mut monitor = QueryMonitor::new(query_monitor_options(&environment)?);
	Arc::get_mut(&mut monitor)
		.expect("new query monitor")
		.dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: events_url(&environment),
		..Default::default()
	})
	.ok();
	Some(monitor)
}
