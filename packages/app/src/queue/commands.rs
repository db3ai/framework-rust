//! Console operations over the host's configured durable queue.

use std::time::Duration;

use serde_json::Value;

use crate::cli::{
	CommandContext, CommandDefinition, CommandError, CommandOption, CommandOptionValue,
	CommandOutput,
};
use crate::App;

use super::{DispatchRequest, Queue, QueueError, RetryOptions};

const HELP: &str = "Queue commands\n\n  queue:make-job NAME\n  queue:dispatch JOB [JSON_OBJECT] [--queue=NAME] [--delay=SECONDS] [--tries=COUNT]\n  queue:failed [--limit=COUNT]\n  queue:retry FAILED_JOB_ID [--queue=NAME] [--delay=SECONDS] [--tries=COUNT]";

/// Registers queue commands over the host's admitted `Queue` or optional `RedisQueueDriver`.
/// `default_queue` applies only to a new dispatch. A replay inherits the historical delivery's queue.
pub fn create_queue_commands(default_queue: &str) -> Result<Vec<CommandDefinition>, CommandError> {
	let default_queue = if default_queue.is_empty() {
		"default"
	} else {
		default_queue
	};
	super::store::validate_queue_name(default_queue).map_err(execution)?;
	let default_queue = default_queue.to_owned();
	let dispatch = CommandDefinition::new(
		"queue:dispatch",
		"Dispatch a named job with a JSON object payload.",
		move |context| {
			let default_queue = default_queue.clone();
			async move { dispatch(context, default_queue).await }
		},
	)?
	.argument("job", true)?
	.argument("data", false)?;
	let retry = CommandDefinition::new(
		"queue:retry",
		"Replay one retained terminal queue failure.",
		retry,
	)?
	.argument("id", true)?;
	Ok(vec![
		producer_options(dispatch)?,
		producer_options(retry)?,
		CommandDefinition::new("queue:failed", "List recent terminal queue failures as JSON.", list_failures)?
			.option(CommandOption::number("limit", "Number of failures to return. Defaults to 100.",
				true, Some(1.0), Some(500.0)))?,
		CommandDefinition::standalone("queue:help", "Show queue operator usage.", |_| async {
			Ok(CommandOutput::success(Value::String(HELP.into())))
		})?,
	])
}

/// Adds the identical routing, delay and attempt options to both producer commands.
fn producer_options(command: CommandDefinition) -> Result<CommandDefinition, CommandError> {
	command
		.option(CommandOption::string(
			"queue",
			"Exact queue to receive this delivery.",
		))?
		.option(CommandOption::number(
			"delay",
			"Delay before the first claim, in seconds.",
			false,
			Some(0.0),
			None,
		))?
		.option(CommandOption::number(
			"tries",
			"Maximum attempts before terminal failure.",
			true,
			Some(1.0),
			Some(1_000_000.0),
		))
}

/// Maps validated options onto the queue's typed operation and precision checks.
fn options(context: &CommandContext) -> Result<RetryOptions, CommandError> {
	let queue = context
		.options
		.get("queue")
		.and_then(CommandOptionValue::as_str);
	if let Some(queue) = queue {
		super::store::validate_queue_name(queue).map_err(execution)?;
	}
	let seconds = context
		.options
		.get("delay")
		.and_then(CommandOptionValue::as_number)
		.unwrap_or(0.0);
	let delay = Duration::try_from_secs_f64(seconds)
		.map_err(|_| CommandError::Arguments("invalid --delay in seconds".into()))?;
	super::store::duration_ms(delay).map_err(execution)?;
	let max_attempts = context
		.options
		.get("tries")
		.and_then(CommandOptionValue::as_number)
		.map(|count| count as u32);
	Ok(RetryOptions {
		queue: queue.map(str::to_owned),
		max_attempts,
		delay,
		..Default::default()
	})
}

/// Enqueues a validated object using the admitted version of the named handler.
async fn dispatch(
	context: CommandContext,
	default_queue: String,
) -> Result<CommandOutput, CommandError> {
	let name = &context.arguments["job"];
	let data: Value =
		serde_json::from_str(context.arguments.get("data").map_or("{}", String::as_str))
			.map_err(|_| CommandError::Arguments("job data must be a JSON object".into()))?;
	if !data.is_object() {
		return Err(CommandError::Arguments(
			"job data must be a JSON object".into(),
		));
	}
	let overrides = options(&context)?;
	let app = context.prepare_app().await?;
	let id = enqueue(&app, name, data, overrides, default_queue).await?;
	Ok(CommandOutput::success(Value::String(format!(
		"[queue] Dispatched {name} as job {id}."
	))))
}

/// Publishes new work on the supplied backend and validates SQL job declarations when required.
async fn enqueue(
	app: &App,
	name: &str,
	data: Value,
	overrides: RetryOptions,
	default_queue: String,
) -> Result<String, CommandError> {
	let destination = overrides.queue.unwrap_or(default_queue);
	#[cfg(feature = "redis-queue")]
	if let Some(redis) = app.provided::<super::redis_backend::RedisQueueDriver>() {
		let envelope =
			super::redis_backend::Envelope::new(name, data, overrides.max_attempts.unwrap_or(3))
				.map_err(execution)?;
		if let Some(queue) = app.provided::<Queue>() {
			return redis.push_named(&queue, &destination, envelope, overrides.delay, None).await.map_err(execution);
		}
		return redis
			.push(&destination, &envelope, overrides.delay, None)
			.await
			.map_err(execution);
	}
	let queue = app.provided::<Queue>().ok_or_else(unavailable)?;
	let declaration = queue
		.declarations()
		.get(name)
		.ok_or_else(|| CommandError::Execution("job is not declared by an active app".into()))?;
	let mut request = DispatchRequest::new(
		declaration.owner.clone(),
		name,
		declaration.payload_version,
		data,
	);
	request.queue = destination;
	request.delay = overrides.delay;
	request.backoff = overrides.backoff;
	request.retry_for = overrides.retry_for;
	if let Some(attempts) = overrides.max_attempts {
		request.max_attempts = attempts;
	}
	queue.dispatch(request).await.map_err(execution)
}

/// Publishes one new delivery while retaining the terminal record and its lineage.
async fn retry(context: CommandContext) -> Result<CommandOutput, CommandError> {
	let source = &context.arguments["id"];
	let overrides = options(&context)?;
	let app = context.prepare_app().await?;
	let id = replay(&app, source, overrides).await?;
	Ok(CommandOutput::success(Value::String(format!(
		"[queue] Retried failed job {source} as job {id}."
	))))
}

/// Lists retained failure summaries from the same transport used for replay.
async fn list_failures(context: CommandContext) -> Result<CommandOutput, CommandError> {
	let limit = context.options.get("limit").and_then(CommandOptionValue::as_number)
		.unwrap_or(100.0) as usize;
	let app = context.prepare_app().await?;
	#[cfg(feature = "redis-queue")]
	if let Some(redis) = app.provided::<super::redis_backend::RedisQueueDriver>() {
		let summaries = redis.failure_summaries(limit).await.map_err(execution)?;
		return Ok(CommandOutput::success(serde_json::json!(summaries)));
	}
	let summaries = app.provided::<Queue>().ok_or_else(unavailable)?
		.failure_summaries(limit).await.map_err(execution)?;
	Ok(CommandOutput::success(serde_json::json!(summaries)))
}

/// Routes replay to the backend owning the terminal failure ID.
async fn replay(app: &App, source: &str, overrides: RetryOptions) -> Result<String, CommandError> {
	#[cfg(feature = "redis-queue")]
	if let Some(redis) = app.provided::<super::redis_backend::RedisQueueDriver>() {
		return redis
			.retry_failed(
				source,
				super::redis_backend::RetryOptions {
					queue: overrides.queue,
					max_tries: overrides.max_attempts,
					delay: overrides.delay,
					..Default::default()
				},
			)
			.await
			.map_err(execution);
	}
	app.provided::<Queue>()
		.ok_or_else(unavailable)?
		.retry_registered(source, overrides)
		.await
		.map_err(execution)
}

/// Refuses producer commands when the host has supplied no installed queue.
fn unavailable() -> CommandError {
	CommandError::Execution("the application queue is unavailable".into())
}

/// Keeps queue errors in the ordinary console diagnostics without including submitted payloads.
fn execution(error: QueueError) -> CommandError {
	CommandError::Execution(error.to_string())
}
