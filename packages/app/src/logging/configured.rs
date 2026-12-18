//! Open db3's configured console, file and development event destinations.

use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;

use crate::devtools::{events_url, interactive, DispatcherOptions, HttpEventDispatcher};
use crate::mail::Mail;

use super::{
	DevtoolsLogTransport, EmailLogOptions, EmailLogTransport, FileTransport, Level, Log, LogError,
	LogFuture, LogTransport, RoutedTransport,
};

/// Presentation of the console destination. File and Devtools records stay structured.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsoleFormat {
	Auto,
	Json,
	Pretty,
}

/// Settings for an application logger. Explicit values take precedence over the process environment.
pub struct LogOptions {
	pub source: Option<String>,
	pub environment: Option<String>,
	pub level: Option<Level>,
	pub console: bool,
	pub console_format: Option<ConsoleFormat>,
	pub file: Option<PathBuf>,
	pub devtools: Option<bool>,
	pub capacity: usize,
}

/// An explicitly selected log destination with its optional admission threshold.
pub struct LogRoute {
	pub destination: LogDestination,
	pub level: Option<Level>,
}

/// A destination owned by the configured logger. Custom and mail factories run
/// only for active routes. Mail itself is resolved at delivery time.
pub enum LogDestination {
	Console,
	File(PathBuf),
	Devtools(Option<String>),
	Custom(Box<dyn FnOnce() -> LogFuture<'static, Arc<dyn LogTransport>> + Send>),
	Email {
		options: EmailLogOptions,
		resolve: Arc<dyn Fn() -> Arc<Mail> + Send + Sync>,
	},
}

impl Default for LogOptions {
	/// Chooses a bounded logger and lets the process select its additional destinations.
	fn default() -> Self {
		Self {
			source: None,
			environment: None,
			level: None,
			console: true,
			console_format: None,
			file: None,
			devtools: None,
			capacity: 256,
		}
	}
}

impl Log {
	/// Opens selected destinations and emits the same JSON envelope as the TypeScript host.
	pub async fn configured(options: LogOptions) -> Result<Self, LogError> {
		Self::configure(options, None).await
	}

	/// Replaces process destinations with the declared routes. An empty list disables delivery.
	pub async fn configured_with_transports(
		options: LogOptions,
		routes: Vec<LogRoute>,
	) -> Result<Self, LogError> {
		Self::configure(options, Some(routes)).await
	}

	/// Resolves process defaults and installs one platform-format logger.
	async fn configure(
		options: LogOptions,
		routes: Option<Vec<LogRoute>>,
	) -> Result<Self, LogError> {
		if options.capacity == 0 {
			return Err(LogError("log capacity must be positive".into()));
		}
		let environment = options
			.environment
			.unwrap_or_else(|| std::env::var("NODE_ENV").unwrap_or_else(|_| "development".into()));
		let source = options.source.unwrap_or_else(|| {
			std::env::var("PLATFORM_LOG_SOURCE")
				.or_else(|_| std::env::var("npm_package_name"))
				.unwrap_or_else(|_| "app".into())
		});
		let level = configured_level(options.level, &environment)?;
		let format = configured_format(options.console_format)?;
		let pretty = format == ConsoleFormat::Pretty
			|| (format == ConsoleFormat::Auto
				&& interactive(&environment)
				&& std::io::stdout().is_terminal());
		let mut log = Self::with_routes(
			open_routes(
				routes.unwrap_or_else(|| {
					default_routes(
						options.console,
						options.file,
						options.devtools,
						&environment,
					)
				}),
				level,
				pretty,
			)
			.await?,
			level,
			options.capacity,
		)?;
		log.platform_records = true;
		log.bindings.extend([
			("source".into(), json!(source)),
			("environment".into(), json!(environment)),
			("pid".into(), json!(std::process::id())),
			(
				"hostname".into(),
				json!(std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into())),
			),
		]);
		Ok(log)
	}
}

/// Derives the legacy process destinations without adding a separate route threshold.
fn default_routes(
	console: bool,
	file: Option<PathBuf>,
	devtools: Option<bool>,
	environment: &str,
) -> Vec<LogRoute> {
	let mut destinations = Vec::new();
	if console {
		destinations.push(LogDestination::Console);
	}
	if let Some(file) = file
		.or_else(|| std::env::var_os("PLATFORM_LOG_FILE").map(PathBuf::from))
		.filter(|path| !path.as_os_str().is_empty())
	{
		destinations.push(LogDestination::File(file));
	}
	if devtools_enabled(devtools, environment) {
		destinations.push(LogDestination::Devtools(None));
	}
	destinations
		.into_iter()
		.map(|destination| LogRoute {
			destination,
			level: Some(Level::Trace),
		})
		.collect()
}

/// Opens active routes and releases already opened destinations on partial startup failure.
async fn open_routes(
	routes: Vec<LogRoute>,
	level: Level,
	pretty: bool,
) -> Result<Vec<RoutedTransport>, LogError> {
	if routes
		.iter()
		.filter(|route| matches!(route.destination, LogDestination::Console))
		.count()
		> 1
	{
		return Err(LogError(
			"configure at most one console log transport".into(),
		));
	}
	let mut opened: Vec<RoutedTransport> = Vec::new();
	if level == Level::Silent {
		return Ok(opened);
	}
	for route in routes {
		let minimum = route.level.unwrap_or(
			if matches!(&route.destination, LogDestination::Email { .. }) {
				Level::Error
			} else {
				level
			},
		);
		if minimum == Level::Silent {
			continue;
		}
		match open_destination(route.destination, pretty).await {
			Ok(destination) => opened.push((minimum, destination)),
			Err(error) => {
				futures_util::future::join_all(opened.iter().map(|(_, transport)| {
					tokio::time::timeout(Duration::from_secs(5), transport.close())
				}))
				.await;
				return Err(error);
			}
		}
	}
	Ok(opened)
}

/// Constructs a single owned destination after route admission is validated.
async fn open_destination(
	destination: LogDestination,
	pretty: bool,
) -> Result<Arc<dyn LogTransport>, LogError> {
	match destination {
		LogDestination::Console => Ok(Arc::new(ConsoleTransport { pretty })),
		LogDestination::File(path) => {
			if let Some(directory) = path
				.parent()
				.filter(|parent| !parent.as_os_str().is_empty())
			{
				tokio::fs::create_dir_all(directory)
					.await
					.map_err(|_| LogError("log directory creation failed".into()))?;
			}
			Ok(Arc::new(FileTransport::open(path).await?))
		}
		LogDestination::Devtools(url) => {
			let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
				url: url.unwrap_or_else(default_events_url),
				..Default::default()
			})
			.map_err(|_| LogError("log Devtools transport open failed".into()))?;
			Ok(Arc::new(DevtoolsLogTransport::best_effort(dispatcher)))
		}
		LogDestination::Custom(create) => create()
			.await
			.map_err(|_| LogError("custom log transport open failed".into())),
		LogDestination::Email { options, resolve } => {
			Ok(Arc::new(EmailLogTransport::routed(options, move || {
				resolve()
			})?))
		}
	}
}

/// Resolves the normal Devtools endpoint when a route omits its URL.
fn default_events_url() -> String {
	let environment = [
		"PLATFORM_DEVTOOLS_EVENTS_URL",
		"PLATFORM_DEVTOOLS_HOST",
		"PLATFORM_DEVTOOLS_API_PORT",
	]
	.into_iter()
	.filter_map(|name| {
		std::env::var(name)
			.ok()
			.map(|value| (name.to_owned(), value))
	})
	.collect();
	events_url(&environment)
}

/// Validates the shared process filter while allowing code to select an explicit level.
fn configured_level(level: Option<Level>, environment: &str) -> Result<Level, LogError> {
	if let Some(level) = level {
		return Ok(level);
	}
	match std::env::var("PLATFORM_LOG_LEVEL").as_deref() {
		Ok("trace") => Ok(Level::Trace),
		Ok("debug") => Ok(Level::Debug),
		Ok("info") => Ok(Level::Info),
		Ok("warn") => Ok(Level::Warn),
		Ok("error") => Ok(Level::Error),
		Ok("fatal") => Ok(Level::Fatal),
		Ok("silent") => Ok(Level::Silent),
		Err(std::env::VarError::NotPresent) if environment == "test" => Ok(Level::Silent),
		Err(std::env::VarError::NotPresent) => Ok(Level::Info),
		_ => Err(LogError(
			"invalid PLATFORM_LOG_LEVEL; expected trace, debug, info, warn, error, fatal or silent"
				.into(),
		)),
	}
}

/// Validates the process presentation setting independently of other destinations.
fn configured_format(format: Option<ConsoleFormat>) -> Result<ConsoleFormat, LogError> {
	if let Some(format) = format {
		return Ok(format);
	}
	match std::env::var("PLATFORM_LOG_FORMAT").as_deref() {
		Ok("auto") | Err(std::env::VarError::NotPresent) => Ok(ConsoleFormat::Auto),
		Ok("json") => Ok(ConsoleFormat::Json),
		Ok("pretty") => Ok(ConsoleFormat::Pretty),
		_ => Err(LogError(
			"invalid PLATFORM_LOG_FORMAT; expected auto, pretty or json".into(),
		)),
	}
}

/// Applies explicit opt-in or the shared interactive development default.
fn devtools_enabled(explicit: Option<bool>, environment: &str) -> bool {
	explicit.unwrap_or_else(|| {
		match std::env::var("PLATFORM_LOG_DEVTOOLS")
			.unwrap_or_default()
			.trim()
			.to_lowercase()
			.as_str()
		{
			"1" | "true" | "yes" | "on" => true,
			"" => interactive(environment),
			_ => false,
		}
	})
}

/// Borrows standard output without closing it when the application stops.
struct ConsoleTransport {
	pretty: bool,
}

impl LogTransport for ConsoleTransport {
	/// Writes one complete sanitized line, formatting only the console copy when requested.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async move {
			let mut output = if self.pretty {
				pretty_line(line)?
			} else {
				line.to_owned()
			};
			output.push('\n');
			tokio::io::stdout()
				.write_all(output.as_bytes())
				.await
				.map_err(|_| LogError("log console write failed".into()))
		})
	}

	/// Flushes the shared console without taking ownership of its handle.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async {
			tokio::io::stdout()
				.flush()
				.await
				.map_err(|_| LogError("log console flush failed".into()))
		})
	}
}

/// Formats a sanitized record for a terminal, keeping its structured context readable.
fn pretty_line(line: &str) -> Result<String, LogError> {
	let mut record = serde_json::from_str::<serde_json::Map<String, Value>>(line)
		.map_err(|_| LogError("invalid console log record".into()))?;
	let level = match record.remove("level").and_then(|level| level.as_u64()) {
		Some(10) => "TRACE",
		Some(20) => "DEBUG",
		Some(40) => "WARN",
		Some(50) => "ERROR",
		Some(60) => "FATAL",
		_ => "INFO",
	};
	let time = record
		.remove("time")
		.and_then(|time| time.as_i64())
		.and_then(chrono::DateTime::from_timestamp_millis)
		.unwrap_or_else(chrono::Utc::now);
	let source = record.remove("source").unwrap_or(Value::Null);
	let message = record.remove("msg").unwrap_or(Value::Null);
	for key in ["environment", "pid", "hostname"] {
		record.remove(key);
	}
	let prefix = format!(
		"[{}] {level} {}: {}",
		time.format("%H:%M:%S%.3f"),
		source.as_str().unwrap_or_default(),
		message.as_str().unwrap_or_default()
	);
	Ok(if record.is_empty() {
		prefix
	} else {
		format!("{prefix} {}", Value::Object(record))
	})
}
