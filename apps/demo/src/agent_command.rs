//! Runs a Notes agent in the prepared application and writes the shared console stream.

use db3_app::ai::{console_run_error, AiStore, ConsoleInvocation, FileAgentStore};
use db3_app::db::Database;
use db3_app::queue::Cancellation;
use db3_demo::{DemoApplication, DemoResult};
use serde_json::Value;
use std::io::{self, Write};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Reads the local app's saved history without starting a listener or selecting a model provider.
pub(super) fn history() -> ExitCode {
	let result = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.map_err(Into::into)
		.and_then(|runtime| {
			runtime.block_on(async {
				tokio::time::timeout(Duration::from_secs(15), read_history()).await?
			})
		});
	match result {
		Ok(()) => ExitCode::SUCCESS,
		Err(error) => {
			eprintln!("{error}");
			ExitCode::FAILURE
		}
	}
}

/// Opens the application's database for one bounded, read-only console command.
async fn read_history() -> DemoResult {
	let args: Vec<_> = std::env::args_os()
		.skip(2)
		.map(|value| value.into_string())
		.collect::<Result<_, _>>()
		.map_err(|_| "history arguments must be UTF-8")?;
	if args.len() < 2 || args.len() > 3 || args.len() == 3 && args[0] != "conversations" {
		return Err(
			"use agents:history conversations AGENT [LIMIT], messages ID or last-run AGENT".into(),
		);
	}
	let limit = args
		.get(2)
		.map(|value| value.parse::<u32>())
		.transpose()?
		.unwrap_or(25);
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let database = Database::connect(&url, 2).await?;
	let result = AiStore::new(database.clone())
		.console_history(&args[0], &args[1], limit)
		.await;
	database.close().await;
	let mut output = io::stdout().lock();
	serde_json::to_writer(&mut output, &result?)?;
	writeln!(output)?;
	Ok(())
}

/// Dispatches the local console role with JSON errors for parsing and application startup.
pub(super) fn main() -> ExitCode {
	let output = Arc::new(ConsoleOutput::default());
	let args = std::env::args_os()
		.skip(2)
		.map(|value| value.into_string())
		.collect::<Result<Vec<_>, _>>();
	let Ok(args) = args else {
		return output.fail("invalid_input", "Agent arguments must be UTF-8.");
	};
	if args == ["--help"] {
		println!("agents:run AGENT --message TEXT [--context JSON] [--conversation ID]");
		return ExitCode::SUCCESS;
	}
	let invocation = match ConsoleInvocation::parse(&args) {
		Ok(invocation) => invocation,
		Err(error) => {
			return output.fail(
				error.code.as_deref().unwrap_or("invalid_input"),
				&error.message,
			)
		}
	};
	let command = AgentCommand {
		invocation,
		output: output.clone(),
	};
	let result = tokio::runtime::Builder::new_multi_thread()
		.enable_all()
		.build()
		.map_err(Into::into)
		.and_then(|runtime| runtime.block_on(super::run(super::Role::AgentRun, Some(&command), None)));
	match result {
		Ok(()) => ExitCode::SUCCESS,
		Err(error) => {
			eprintln!("{error}");
			if output.terminal.load(Ordering::Relaxed) {
				ExitCode::FAILURE
			} else {
				output.fail(
					"agent_startup_failed",
					"The application could not start the agent.",
				)
			}
		}
	}
}

/// One validated console invocation with trusted application values.
pub(super) struct AgentCommand {
	invocation: ConsoleInvocation,
	output: Arc<ConsoleOutput>,
}

impl AgentCommand {
	/// Binds the selected agent and cancels the ordinary durable runner if its console disconnects.
	pub(super) async fn execute(&self, app: &DemoApplication) -> DemoResult {
		let cancellation = Cancellation::new();
		let context = self.invocation.call_context(cancellation.clone());
		let files = FileAgentStore::new("db3/agents");
		let agent = match app
			.services
			.bind_console_agent(
				&self.invocation.name,
				&files,
				&context,
				&self.invocation.values,
			)
			.await
		{
			Ok(agent) => agent,
			Err(error) => {
				self.output.emit(&console_run_error(
					None,
					None,
					"agent_unavailable",
					"The selected agent is unavailable.",
				))?;
				return Err(error.into());
			}
		};
		let stop = cancellation.clone();
		let signals = tokio::spawn(async move {
			let _ = super::shutdown_signal().await;
			stop.cancel();
		});
		let output = self.output.clone();
		let result = agent
			.stream_console(
				self.invocation.message.clone(),
				context,
				Arc::new(move |event| {
					if output.emit(&event).is_err() {
						cancellation.cancel();
					}
				}),
			)
			.await;
		signals.abort();
		let _ = signals.await;
		if self.output.failed.load(Ordering::Relaxed) {
			return Err("could not write the agent stream".into());
		}
		result.map(|_| ()).map_err(Into::into)
	}
}

#[derive(Default)]
struct ConsoleOutput {
	terminal: AtomicBool,
	failed: AtomicBool,
}

impl ConsoleOutput {
	/// Flushes one complete NDJSON event so a pipe can observe it before model completion.
	fn emit(&self, event: &Value) -> io::Result<()> {
		let mut output = io::stdout().lock();
		let result = serde_json::to_writer(&mut output, event)
			.map_err(io::Error::from)
			.and_then(|()| writeln!(output))
			.and_then(|()| output.flush());
		if result.is_err() {
			self.failed.store(true, Ordering::Relaxed);
		} else if matches!(event["type"].as_str(), Some("run.error" | "run.completed")) {
			self.terminal.store(true, Ordering::Relaxed);
		}
		result
	}

	/// Reports startup or input failure through stdout and returns a nonzero process status.
	fn fail(&self, code: &str, message: &str) -> ExitCode {
		let _ = self.emit(&console_run_error(None, None, code, message));
		ExitCode::FAILURE
	}
}
