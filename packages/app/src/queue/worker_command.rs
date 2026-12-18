//! Worker console admission shared by hosts with different queue backends.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use crate::cli::{
	CommandDefinition, CommandError, CommandExecution, CommandOption, CommandOptionValue,
	CommandOutput,
};

use super::Cancellation;

const MAX_WORKER_INTERVAL_MS: u64 = i32::MAX as u64;
const DEFAULT_MAX_JOBS_PER_TICK: usize = 5;

/// Application-defined queue selection and capacity for one worker pool.
#[derive(Clone, Debug, Default)]
pub struct WorkerPool {
	/// Exact queue names in admission order. An omitted list uses the default queue.
	pub queues: Option<Vec<String>>,
	/// Discovers all queues in the current backend namespace.
	pub all: bool,
	/// Exact memberships removed from the selection before any claim.
	pub exclude: Vec<String>,
	/// Maximum concurrent attempts. Zero uses one slot.
	pub concurrency: usize,
	/// Consecutive deliveries per slot before the next backend wait. Zero uses the process default.
	pub max_jobs_per_tick: usize,
	/// Idle delay and window for spreading startup, when configured by the application.
	pub interval: Option<Duration>,
	/// Spreads initial slot admission independently over one interval.
	pub stagger: bool,
}

impl WorkerPool {
	/// Describes the configured queue expression for console output.
	pub fn label(&self) -> String {
		if self.all {
			"*".into()
		} else {
			self.queues
				.as_deref()
				.map_or_else(|| "default".into(), |names| names.join(", "))
		}
	}

	/// Checks application-supplied names and applies the omitted defaults before boot.
	fn normalize(mut self, default_queue: &str) -> Result<Self, CommandError> {
		self.concurrency = self.concurrency.max(1);
		if self.max_jobs_per_tick == 0 {
			self.max_jobs_per_tick = process_tick_limit();
		}
		if self.concurrency > 32 {
			return Err(arguments("worker concurrency must be between 1 and 32"));
		}
		if self
			.interval
			.is_some_and(|interval| interval.as_millis() > MAX_WORKER_INTERVAL_MS as u128)
		{
			return Err(arguments("invalid worker interval"));
		}
		self.exclude = exact_names(self.exclude)?;
		if !self.all {
			let queues = exact_names(self.queues.unwrap_or_else(|| list(default_queue)))?;
			if queues.iter().all(|name| self.exclude.contains(name)) {
				return Err(arguments(
					"worker queue selection leaves no eligible queues",
				));
			}
			self.queues = Some(queues);
		}
		Ok(self)
	}

	/// Applies console overrides before the named pool settings.
	fn with_console_settings(mut self, override_ms: Option<u64>, count: Option<usize>) -> Self {
		let duration = override_ms
			.map(Duration::from_millis)
			.or(self.interval)
			.unwrap_or(Duration::from_secs(1));
		self.interval = Some(duration.max(Duration::from_millis(100)));
		if let Some(count) = count {
			self.max_jobs_per_tick = count;
		}
		self
	}
}

/// Resolved worker mode and pools, with arguments checked before host startup.
pub struct WorkerCommand {
	/// Each pool owns independent admission slots.
	pub pools: Vec<WorkerPool>,
	/// Operator-facing label for this worker process.
	pub name: String,
	/// Processes at most one currently eligible delivery and returns.
	pub once: bool,
	/// Displays execution outcomes while the continuous worker runs.
	pub verbose: bool,
}

impl WorkerCommand {
	/// Resolves continuous named pools for an embedded host using the worker console's settings.
	pub fn for_named_pools(names: &str, pools: &BTreeMap<String, WorkerPool>) -> Result<Self, CommandError> {
		let options = BTreeMap::from([("pool".into(), CommandOptionValue::String(names.into()))]);
		let fallback = std::env::var("QUEUE_NAME").ok();
		selection(&BTreeMap::new(), &options, pools, None, fallback.as_deref())
	}
}

/// Registers a backend-independent worker command and its short alias.
/// The callback owns startup, supervision and drain for the chosen transport.
pub fn create_queue_worker_command<F, Task>(
	pools: BTreeMap<String, WorkerPool>,
	execute: F,
) -> Result<CommandDefinition, CommandError>
where
	F: Fn(WorkerCommand, Cancellation) -> Task + Send + Sync + 'static,
	Task: Future<Output = Result<CommandOutput, CommandError>> + Send + 'static,
{
	let pools = Arc::new(pools);
	let execute = Arc::new(execute);
	CommandDefinition::standalone(
		"queue:work",
		"Run selected queue workers or process one delivery.",
		move |context| {
			let pools = Arc::clone(&pools);
			let execute = Arc::clone(&execute);
			async move {
				let profile = std::env::var("DB3_QUEUES").ok();
				let fallback = std::env::var("QUEUE_NAME").ok();
				let command = selection(&context.arguments, &context.options, &pools, profile.as_deref(), fallback.as_deref())?;
				execute(command, context.signal).await
			}
		},
	)?
	.alias("queue")?
	.argument("queue", false)?
	.option(CommandOption::string("queue", "Consume one exact queue."))?
	.option(CommandOption::string(
		"queues",
		"Comma-separated names, or * for all queues.",
	))?
	.option(CommandOption::string(
		"exclude-queues",
		"Comma-separated names to skip.",
	))?
	.option(CommandOption::string(
		"pool",
		"Use app-defined pools and their admission slots.",
	))?
	.option(CommandOption::boolean(
		"once",
		"Process at most one available delivery.",
	))?
	.option(CommandOption::boolean(
		"verbose",
		"Include delivery outcomes.",
	))?
	.option(CommandOption::string(
		"name",
		"Operator-facing worker name.",
	))?
	.option(CommandOption::number(
		"interval",
		"Worker interval in milliseconds.",
		true,
		Some(1.0),
		Some(MAX_WORKER_INTERVAL_MS as f64),
	))?
	.option(CommandOption::number(
		"max-jobs",
		"Maximum deliveries per slot before the next backend wait.",
		true,
		Some(1.0),
		None,
	))
	.map(|command| command.execution(CommandExecution::Worker))
}

/// Resolves explicit flags first, then the process admission profile and default queue.
fn selection(
	arguments_by_name: &BTreeMap<String, String>,
	options: &BTreeMap<String, CommandOptionValue>,
	pools: &BTreeMap<String, WorkerPool>,
	profile: Option<&str>,
	fallback: Option<&str>,
) -> Result<WorkerCommand, CommandError> {
	let read = |option: &str| {
		options
			.get(option)
			.and_then(CommandOptionValue::as_str)
			.map(str::trim)
			.map(|value| {
				if value.is_empty() {
					Err(arguments(format!("--{option} requires a non-empty value")))
				} else {
					Ok(value)
				}
			})
			.transpose()
	};
	let enabled = |option| {
		options
			.get(option)
			.and_then(CommandOptionValue::as_bool)
			.unwrap_or(false)
	};
	let once = enabled("once");
	let verbose =
		enabled("verbose") || env_enabled("QUEUE_WORKER_VERBOSE") || env_enabled("QUEUE_VERBOSE");
	let name = read("name")?
		.map(str::to_owned)
		.or_else(|| {
			std::env::var("QUEUE_WORKER_NAME")
				.ok()
				.map(|value| value.trim().to_owned())
				.filter(|value| !value.is_empty())
		})
		.unwrap_or_else(|| "queue-worker".into());
	let interval = options
		.get("interval")
		.and_then(CommandOptionValue::as_number)
		.or_else(|| {
			std::env::var("QUEUE_WORKER_INTERVAL_MS")
				.ok()?
				.trim()
				.parse()
				.ok()
		})
		.filter(|value| (1.0..=MAX_WORKER_INTERVAL_MS as f64).contains(value))
		.map(|value| value as u64);
	let count = options
		.get("max-jobs")
		.and_then(CommandOptionValue::as_number)
		.map(|value| value as usize)
		.or_else(environment_tick_limit);
	let fallback = fallback
		.filter(|value| !value.is_empty())
		.unwrap_or("default");
	let single = read("queue")?.or_else(|| arguments_by_name.get("queue").map(String::as_str));
	let named = read("queues")?;
	let excluded = read("exclude-queues")?;
	let selections = if let Some(pool) = read("pool")? {
		if single.is_some() || named.is_some() || excluded.is_some() {
			return Err(arguments(
				"--pool cannot be combined with queue selection flags",
			));
		}
		let pool_names = list(pool);
		if once && pool_names.len() != 1 {
			return Err(arguments("--once works one pool at a time"));
		}
		let mut seen = HashSet::new();
		pool_names
			.into_iter()
			.map(|name| {
				if name.is_empty() || !seen.insert(name.clone()) {
					return Err(arguments(
						"--pool takes distinct pool names separated by commas",
					));
				}
				pools
					.get(&name)
					.cloned()
					.ok_or_else(|| arguments(format!("unknown worker pool {name:?}")))?
					.with_console_settings(interval, count)
					.normalize(fallback)
			})
			.collect::<Result<_, _>>()?
	} else {
		if single.is_some() && named.is_some() {
			return Err(arguments("use --queues or --queue, not both"));
		}
		let (all, queues) = if let Some(explicit) = named.or(single) {
			queue_list(explicit, false)?
		} else if let Some(profile) = profile {
			queue_list(profile, true)?
		} else {
			queue_list(fallback, false)?
		};
		let pool = WorkerPool {
			all,
			queues,
			exclude: excluded.map(list).unwrap_or_default(),
			concurrency: 1,
			..Default::default()
		};
		vec![pool
			.with_console_settings(interval, count)
			.normalize(fallback)?]
	};
	Ok(WorkerCommand {
		pools: selections,
		name,
		once,
		verbose,
	})
}

/// Reads positive process options with the same whole-delivery rounding as TypeScript.
fn environment_tick_limit() -> Option<usize> {
	let value: f64 = std::env::var("QUEUE_WORKER_MAX_JOBS_PER_TICK")
		.ok()?
		.trim()
		.parse()
		.ok()?;
	(value.is_finite() && value > 0.0).then(|| (value as usize).max(1))
}

/// Resolves the process limit for hosts that construct native workers directly.
pub(super) fn process_tick_limit() -> usize {
	environment_tick_limit().unwrap_or(DEFAULT_MAX_JOBS_PER_TICK)
}

/// Reads the enabled forms supported by worker verbosity settings.
fn env_enabled(name: &str) -> bool {
	matches!(std::env::var(name).as_deref(), Ok("true" | "1" | "yes"))
}

/// Interprets a wildcard or a comma-separated list without widening an empty Cloud profile.
fn queue_list(
	value: &str,
	process_profile: bool,
) -> Result<(bool, Option<Vec<String>>), CommandError> {
	if value.trim() == "*" {
		return Ok((true, None));
	}
	let mut names = list(value);
	if process_profile {
		names.retain(|name| !name.is_empty());
		if names.is_empty() {
			return Err(arguments(
				"DB3_QUEUES is empty, so this process takes no queues",
			));
		}
	}
	Ok((false, Some(names)))
}

/// Splits a console selection and trims separator padding.
fn list(value: &str) -> Vec<String> {
	value.split(',').map(str::trim).map(str::to_owned).collect()
}

/// Validates names and preserves the caller's first occurrence of each queue.
fn exact_names(mut names: Vec<String>) -> Result<Vec<String>, CommandError> {
	if names.iter().any(|name| {
		name.is_empty()
			|| name.trim() != name
			|| name == "*"
			|| name.len() > 240
			|| name.contains('\0')
	}) {
		return Err(arguments("queue names must be non-empty exact names"));
	}
	let mut seen = HashSet::new();
	names.retain(|name| seen.insert(name.clone()));
	Ok(names)
}

/// Reports arguments that cannot form a runnable selection.
fn arguments(message: impl Into<String>) -> CommandError {
	CommandError::Arguments(message.into())
}
