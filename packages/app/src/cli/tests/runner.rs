//! Typed argv, aliases, lazy startup and owned host lifecycle contracts.

use super::*;
use crate::AppOptions;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Produces a standalone command whose output exposes only validated handler input.
fn options_command() -> CommandDefinition {
	CommandDefinition::standalone(
		"lead_tools:refresh",
		"Refresh records",
		|context| async move {
			Ok(CommandOutput::success(
				serde_json::json!({"arguments":context.arguments,"options":context.options}),
			))
		},
	)
	.unwrap()
	.argument("value", true)
	.unwrap()
	.alias("refresh")
	.unwrap()
	.option(CommandOption::string("name", "Label").required())
	.unwrap()
	.option(
		CommandOption::strings("tag", "Tags")
			.default(CommandOptionValue::Strings(vec!["default".into()])),
	)
	.unwrap()
	.option(
		CommandOption::boolean("verbose", "Detailed output")
			.default(CommandOptionValue::Boolean(true)),
	)
	.unwrap()
	.option(
		CommandOption::number("count", "Batch size", true, Some(1.0), Some(10.0))
			.default(CommandOptionValue::Number(3.0)),
	)
	.unwrap()
}
/// Converts literal test argv without invoking shell parsing or interpolation.
fn args(values: &[&str]) -> Vec<String> {
	values.iter().map(|value| (*value).into()).collect()
}

/// Validates typed options before startup and preserves equals signs and literal dash-prefixed positionals.
#[tokio::test]
async fn aliases_options_defaults_and_end_marker_share_one_contract() {
	let mut registry = CommandRegistry::new();
	registry.register(options_command()).unwrap();
	let cli = Cli::new(registry);
	let result = cli
		.run(&args(&[
			"refresh",
			"--name=a=b=c",
			"--tag",
			"one",
			"--tag=two",
			"--verbose=false",
			"--count",
			"2",
			"--",
			"--literal",
		]))
		.await;
	assert_eq!(result.exit_code, 0);
	let value: Value = serde_json::from_str(&result.output[0]).unwrap();
	assert_eq!(value["arguments"]["value"], "--literal");
	assert_eq!(value["options"]["name"], "a=b=c");
	assert_eq!(value["options"]["tag"], serde_json::json!(["one", "two"]));
	assert_eq!(value["options"]["verbose"], false);
	assert_eq!(value["options"]["count"], 2.0);
	assert_eq!(
		cli.commands()
			.iter()
			.filter(|command| command.name == "lead_tools:refresh")
			.count(),
		1
	);
	assert!(
		cli.commands()
			.iter()
			.find(|command| command.name == "repl")
			.unwrap()
			.interactive
	);
	assert!(cli.run(&args(&["refresh", "--help"])).await.output[0].contains("--count=<number>"));
	assert_eq!(cli.run(&args(&["list", "--json"])).await.exit_code, 0);
}

/// Invalid input/help/catalogue never invoke the configured factory or operational bootstrap.
#[tokio::test]
async fn invalid_or_inspection_invocations_never_start_the_app() {
	let created = Arc::new(AtomicUsize::new(0));
	let prepared = Arc::new(AtomicUsize::new(0));
	let mut registry = CommandRegistry::new();
	registry.register(options_command()).unwrap();
	let factory_count = created.clone();
	let preparation_count = prepared.clone();
	let cli = Cli::new(registry)
		.create_app(move || {
			factory_count.fetch_add(1, Ordering::SeqCst);
			async { Ok(Arc::new(App::new(AppOptions::default()).unwrap())) }
		})
		.prepare_app(move |_| {
			preparation_count.fetch_add(1, Ordering::SeqCst);
			async { Ok(()) }
		});
	for values in [
		vec!["refresh", "--name"],
		vec!["refresh", "v", "--unknown"],
		vec!["refresh", "v", "--name=x", "--count=NaN"],
		vec!["refresh", "v", "--name=x", "--count=2.5"],
		vec!["refresh", "v", "--name=x", "--name=y"],
		vec!["refresh", "v", "--name=x", "--count=11"],
	] {
		assert_eq!(cli.run(&args(&values)).await.exit_code, 1);
	}
	assert_eq!(cli.run(&args(&["--help"])).await.exit_code, 0);
	assert_eq!(cli.run(&args(&["refresh", "--help"])).await.exit_code, 0);
	assert_eq!(cli.run(&args(&["list", "--json"])).await.exit_code, 0);
	assert_eq!(created.load(Ordering::SeqCst), 0);
	assert_eq!(prepared.load(Ordering::SeqCst), 0);
}

/// Canonical/alias collisions cannot partially register a command or alter detached option metadata.
#[test]
fn alias_and_option_declarations_fail_atomically() {
	let mut registry = CommandRegistry::new();
	registry.register(options_command()).unwrap();
	let other = CommandDefinition::standalone("other", "Other", |_| async {
		Ok(CommandOutput::success(Value::Null))
	})
	.unwrap()
	.alias("refresh")
	.unwrap();
	assert!(registry.register(other).is_err());
	assert!(!registry.contains("other"));
	assert!(options_command()
		.option(CommandOption::boolean("help", "Reserved"))
		.is_err());
	assert!(options_command()
		.option(CommandOption::number(
			"bad",
			"Bad",
			true,
			Some(4.0),
			Some(2.0)
		))
		.is_err());
	assert!(options_command()
		.option(CommandOption::string("bad", "Bad").default(CommandOptionValue::Boolean(true)))
		.is_err());
	let mut metadata = registry.describe();
	metadata[0].options.clear();
	assert_eq!(registry.describe()[0].options.len(), 4);
}

/// Shares preparation once and closes owned applications after success, failure and controller panic.
#[tokio::test]
async fn owned_runner_prepares_once_and_always_closes_the_host() {
	let created = Arc::new(AtomicUsize::new(0));
	let closed = Arc::new(AtomicUsize::new(0));
	let prepared = Arc::new(AtomicUsize::new(0));
	let mut registry = CommandRegistry::new();
	registry
		.register(
			CommandDefinition::new("prepare", "Prepare", |context| async move {
				let (left, right) = tokio::join!(context.prepare_app(), context.prepare_app());
				assert!(Arc::ptr_eq(&left?, &right?));
				Ok(CommandOutput::success("prepared"))
			})
			.unwrap(),
		)
		.unwrap();
	registry
		.register(
			CommandDefinition::new("fail", "Fail", |_| async {
				Err(CommandError::Execution("fixture failure".into()))
			})
			.unwrap(),
		)
		.unwrap();
	registry
		.register(
			CommandDefinition::new("panic", "Panic", |_| async {
				panic!("fixture controller panic")
			})
			.unwrap(),
		)
		.unwrap();
	let factory_count = created.clone();
	let close_count = closed.clone();
	let preparation_count = prepared.clone();
	let cli = Cli::new(registry)
		.create_app(move || {
			let close_count = close_count.clone();
			factory_count.fetch_add(1, Ordering::SeqCst);
			async move {
				let app = Arc::new(App::new(AppOptions::default()).unwrap());
				app.on_close(move || async move {
					close_count.fetch_add(1, Ordering::SeqCst);
					Ok(())
				})
				.unwrap();
				Ok(app)
			}
		})
		.prepare_app(move |_| {
			preparation_count.fetch_add(1, Ordering::SeqCst);
			async { Ok(()) }
		});
	assert_eq!(cli.run(&args(&["prepare"])).await.exit_code, 0);
	assert_eq!(cli.run(&args(&["fail"])).await.exit_code, 1);
	assert_eq!(cli.run(&args(&["panic"])).await.exit_code, 1);
	assert_eq!(created.load(Ordering::SeqCst), 3);
	assert_eq!(closed.load(Ordering::SeqCst), 3);
	assert_eq!(prepared.load(Ordering::SeqCst), 1);
}

/// Cancellation remains cooperative so service-owned workers drain before application cleanup.
#[tokio::test]
async fn worker_cancellation_awaits_drain_and_closes_afterward() {
	let entered = Arc::new(tokio::sync::Notify::new());
	let drained = Arc::new(AtomicUsize::new(0));
	let closed = Arc::new(AtomicUsize::new(0));
	let mut registry = CommandRegistry::new();
	let action_entered = entered.clone();
	let action_drained = drained.clone();
	registry
		.register(
			CommandDefinition::new("work", "Worker", move |context| {
				let entered = action_entered.clone();
				let drained = action_drained.clone();
				async move {
					entered.notify_one();
					context.signal.cancelled().await;
					drained.store(1, Ordering::SeqCst);
					Ok(CommandOutput::success("drained"))
				}
			})
			.unwrap()
			.execution(CommandExecution::Worker),
		)
		.unwrap();
	let close_count = closed.clone();
	let verify_drained = drained.clone();
	let cli = Cli::new(registry).create_app(move || {
		let count = close_count.clone();
		let drained = verify_drained.clone();
		async move {
			let app = Arc::new(App::new(AppOptions::default()).unwrap());
			app.on_close(move || async move {
				assert_eq!(drained.load(Ordering::SeqCst), 1);
				count.fetch_add(1, Ordering::SeqCst);
				Ok(())
			})
			.unwrap();
			Ok(app)
		}
	});
	let signal = Cancellation::new();
	let stop = signal.clone();
	let worker = tokio::spawn(async move { cli.run_with_signal(&args(&["work"]), signal).await });
	entered.notified().await;
	stop.cancel();
	assert_eq!(worker.await.unwrap().exit_code, 0);
	assert_eq!(closed.load(Ordering::SeqCst), 1);
}

/// Programmatic nested command invocation starts fresh rather than inheriting an HTTP caller's identity.
#[tokio::test]
async fn command_factory_and_body_do_not_inherit_ambient_authentication() {
	let database = crate::db::Database::from_pool(
		sqlx::mysql::MySqlPoolOptions::new()
			.connect_lazy("mysql://localhost/unused")
			.unwrap(),
	);
	let auth = Arc::new(
		crate::auth::Auth::new(
			database,
			crate::auth::AuthOptions::default(),
			Arc::new(crate::security::ScryptPasswordHash::default()),
		)
		.unwrap(),
	);
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	app.provide(auth.clone()).unwrap();
	let mut commands = CommandRegistry::new();
	let handler_auth = auth.clone();
	commands
		.register(
			CommandDefinition::new("inspect", "Inspect", move |_| {
				assert!(handler_auth.user().is_none());
				let auth = handler_auth.clone();
				async move {
					assert!(auth.user().is_none());
					Ok(CommandOutput::success("fresh"))
				}
			})
			.unwrap(),
		)
		.unwrap();
	let bob = crate::auth::Identity {
		id: "bob".into(),
		name: "Bob".into(),
		email: "bob@example.invalid".into(),
		email_verified_at: None,
		avatar_url: None,
	};
	auth.run_with_user(bob, async {
		assert_eq!(
			commands.execute("inspect", &[], app).await.unwrap().value,
			"fresh"
		);
		assert_eq!(auth.require_user().unwrap().id, "bob");
	})
	.await;
}
