//! Persistent Rust-console state, safe tokenization and owned-host cleanup contracts.

use super::*;
use crate::AppOptions;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Builds a real command whose repeated calls share one application service instance.
fn registry() -> CommandRegistry {
	let mut commands = CommandRegistry::new();
	commands
		.register(
			CommandDefinition::new("count", "Count", |context| async move {
				let value = context
					.app
					.service(|| AtomicUsize::new(0))
					.fetch_add(1, Ordering::SeqCst)
					+ 1;
				Ok(CommandOutput::success(value))
			})
			.unwrap(),
		)
		.unwrap();
	commands
}

/// Persists JSON bindings, resets app values and awaits compiled service operations on one host.
#[tokio::test]
async fn persistent_console_restores_bindings_and_shares_host_services() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut repl = ReplSession::new(
		app,
		registry(),
		vec![],
		BTreeMap::from([("initial".into(), serde_json::json!({"value":1}))]),
	)
	.unwrap();
	assert_eq!(
		repl.evaluate("let item = {\"value\":2}")
			.await
			.unwrap()
			.value,
		serde_json::json!({"value":2})
	);
	assert_eq!(repl.evaluate("item.value").await.unwrap().value, 2);
	assert_eq!(repl.evaluate("123.4").await.unwrap().value, 123.4);
	assert_eq!(
		repl.evaluate("\"dot.value\"").await.unwrap().value,
		"dot.value"
	);
	assert_eq!(repl.evaluate(".call count").await.unwrap().value, 1);
	assert_eq!(repl.evaluate(".call count").await.unwrap().value, 2);
	repl.evaluate(".clear").await.unwrap();
	assert!(repl.evaluate("item").await.is_err());
	assert_eq!(repl.evaluate("initial.value").await.unwrap().value, 1);
	assert!(repl
		.evaluate("app.directory")
		.await
		.unwrap()
		.value
		.is_string());
	assert!(repl.evaluate(".exit").await.unwrap().exit);
}

/// Quotes remain literal input; malformed quotes fail without ever invoking a shell.
#[test]
fn console_tokenization_preserves_literal_values_without_shell_evaluation() {
	assert_eq!(
		tokenize("count 'a b' \"c=d\" '$(touch /tmp/not-executed)' \\\"quoted\\\"").unwrap(),
		vec![
			"count",
			"a b",
			"c=d",
			"$(touch /tmp/not-executed)",
			"\"quoted\""
		]
	);
	assert!(tokenize("count 'unfinished").is_err());
}

/// End-of-input and explicit exit close one owned host while preserving input/output adapters.
#[tokio::test]
async fn console_runner_closes_owned_host_after_input_finishes() {
	let closed = Arc::new(AtomicUsize::new(0));
	let close_count = closed.clone();
	let cli = Cli::new(registry()).create_app(move || {
		let close_count = close_count.clone();
		async move {
			let app = Arc::new(App::new(AppOptions::default()).unwrap());
			app.on_close(move || async move {
				close_count.fetch_add(1, Ordering::SeqCst);
				Ok(())
			})
			.unwrap();
			Ok(app)
		}
	});
	let input = b".call count\nlet x = {\"value\":3}\nx.value\n.clear\n.exit\n";
	let mut reader = tokio::io::BufReader::new(&input[..]);
	let mut output = vec![];
	cli.run_repl_owned(
		&mut reader,
		&mut output,
		vec![],
		BTreeMap::new(),
		Cancellation::new(),
	)
	.await
	.unwrap();
	assert_eq!(closed.load(Ordering::SeqCst), 1);
	let output = String::from_utf8(output).unwrap();
	assert!(output.contains("db3> 1\n"));
	assert!(output.contains("db3> 3\n"));
}
