use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::AppOptions;

/// Creates a command whose observable invocation count distinguishes inspection from execution.
fn counted(count: Arc<AtomicUsize>) -> CommandDefinition {
	CommandDefinition::new("import", "Import contacts", move |context| {
		let count = Arc::clone(&count);
		async move {
			count.fetch_add(1, Ordering::SeqCst);
			Ok(CommandOutput::success(context.arguments["file"].clone()))
		}
	})
	.unwrap()
	.argument("file", true)
	.unwrap()
	.argument("mode", false)
	.unwrap()
}

/// Invalid inputs and metadata discovery cannot start a command or replace its owner.
#[tokio::test]
async fn validates_before_execution_and_preserves_original() {
	let count = Arc::new(AtomicUsize::new(0));
	let command = counted(Arc::clone(&count));
	let mut registry = CommandRegistry::new();
	registry
		.register(command.scoped("crm:reports").unwrap())
		.unwrap();
	assert_eq!(command.name(), "import");
	assert!(registry
		.register(command.scoped("crm:reports").unwrap())
		.is_err());
	let mut detached = registry.describe();
	detached[0].arguments.clear();
	assert_eq!(registry.describe()[0].arguments.len(), 2);
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	assert!(registry
		.execute("crm:reports:import", &[], Arc::clone(&app))
		.await
		.is_err());
	assert!(registry
		.execute(
			"crm:reports:import",
			&["a".into(), "b".into(), "c".into()],
			Arc::clone(&app)
		)
		.await
		.is_err());
	assert!(registry
		.execute("missing", &[], Arc::clone(&app))
		.await
		.is_err());
	assert_eq!(count.load(Ordering::SeqCst), 0);
	let result = registry
		.execute("crm:reports:import", &["contacts.csv".into()], app)
		.await
		.unwrap();
	assert_eq!(result, CommandOutput::success("contacts.csv"));
	assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// Arguments cannot be duplicated or made ambiguous by required-after-optional declarations.
#[test]
fn rejects_ambiguous_definitions() {
	let command = counted(Arc::new(AtomicUsize::new(0)));
	assert!(command.clone().argument("file", false).is_err());
	assert!(command.clone().argument("required", true).is_err());
	for name in ["", ":import", "crm::import", "crm/import", "$(import)"] {
		assert!(CommandDefinition::new(name, "Test", |_| async {
			Ok(CommandOutput::success(Value::Null))
		})
		.is_err());
	}
	assert!(command.scoped("crm/reports").is_err());
}

/// Command execution uses the host's existing services and preserves domain exit status.
#[tokio::test]
async fn shares_host_and_propagates_output() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let counter = app.service(|| AtomicUsize::new(0));
	let mut registry = CommandRegistry::new();
	registry
		.register(
			CommandDefinition::new("check", "Check records", |context| async move {
				context
					.app
					.service(|| AtomicUsize::new(100))
					.fetch_add(1, Ordering::SeqCst);
				Ok(CommandOutput {
					exit_code: 2,
					value: serde_json::json!({"blocked": true}),
				})
			})
			.unwrap(),
		)
		.unwrap();
	assert_eq!(
		registry
			.execute("check", &[], Arc::clone(&app))
			.await
			.unwrap()
			.exit_code,
		2
	);
	assert_eq!(counter.load(Ordering::SeqCst), 1);
	app.on_close(|| async { Ok(()) }).unwrap();
	app.close().await.unwrap();
}

/// Synchronous handler setup executes inside the command scope, including nested calls.
#[tokio::test]
async fn scopes_handler_factory_before_its_future_is_created() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut registry = CommandRegistry::new();
	registry
		.register(
			CommandDefinition::new("inspect", "Inspect command scope", |context| {
				assert!(context.app.request_context().active());
				assert!(context
					.app
					.request_context()
					.get::<String>("actor")
					.is_none());
				context
					.app
					.request_context()
					.set("actor", String::from("command"))
					.unwrap();
				async move {
					Ok(CommandOutput::success(
						context
							.app
							.request_context()
							.get::<String>("actor")
							.unwrap()
							.as_str(),
					))
				}
			})
			.unwrap(),
		)
		.unwrap();
	app.request_context()
		.run(async {
			app.request_context()
				.set("actor", String::from("outer"))
				.unwrap();
			assert_eq!(
				registry
					.execute("inspect", &[], Arc::clone(&app))
					.await
					.unwrap()
					.value,
				"command"
			);
			assert_eq!(
				app.request_context()
					.get::<String>("actor")
					.unwrap()
					.as_str(),
				"outer"
			);
		})
		.await;
	assert!(!app.request_context().active());
}
