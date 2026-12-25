//! Per-turn command ownership and incremental output for the native shell.

use super::coding_shell::{bound_shell_text, CodingCommandResult, CodingCommandRunner};
use super::{AiError, AiFuture, ErrorKind, Tool, ToolContext, ToolDefinition};
use crate::queue::Cancellation;
use serde_json::{json, Value};
use std::{
	cell::RefCell,
	collections::HashMap,
	future::Future,
	sync::{Arc, Mutex},
	time::Duration,
};
use tokio::{task::JoinHandle, time::Instant};

pub(super) const NAME: &str = "running_command";

tokio::task_local! {
	/// A fresh registry per run, including retries. Never share handles through a cloned Agent.
	static COMMANDS: RefCell<Registry>;
}

#[derive(Default)]
struct Registry {
	sequence: u64,
	active: HashMap<u64, Command>,
}

/// Restricts running commands to one logical agent execution, including all its model calls.
pub(super) async fn scoped<T>(work: impl Future<Output = T>) -> T {
	COMMANDS
		.scope(RefCell::default(), async {
			let result = work.await;
			let commands =
				COMMANDS.with(|registry| std::mem::take(&mut registry.borrow_mut().active));
			for command in commands.values() {
				command.cancel.cancel();
				command.task.abort();
			}
			for mut command in commands.into_values() {
				let _ = (&mut command.task).await;
			}
			result
		})
		.await
}

/// Bounded, interleaved output for a workspace that supports streaming.
#[derive(Clone)]
pub struct CommandOutput {
	state: Arc<Mutex<Stream>>,
	watcher: ToolContext,
}

struct Stream {
	pending: String,
	last: Instant,
	streamed: bool,
	progress: Option<Instant>,
}

impl CommandOutput {
	/// Accepts decoded stdout or stderr as it arrives. Progress always belongs to the original shell call.
	pub fn write(&self, text: &str) {
		if text.is_empty() {
			return;
		}
		let mut stream = self.state.lock().unwrap_or_else(|e| e.into_inner());
		let now = Instant::now();
		stream.last = now;
		stream.streamed = true;
		const MAX_BYTES: usize = 2_000_000;
		if text.len() >= MAX_BYTES {
			stream.pending.clear();
			stream
				.pending
				.push_str(&text[text.ceil_char_boundary(text.len() - MAX_BYTES)..]);
		} else {
			if stream.pending.len() + text.len() > MAX_BYTES {
				let cut = stream.pending.ceil_char_boundary(
					stream
						.pending
						.len()
						.saturating_sub((MAX_BYTES - text.len()) / 2),
				);
				stream.pending.drain(..cut);
			}
			stream.pending.push_str(text);
		}
		if stream
			.progress
			.is_none_or(|last| now.duration_since(last) >= Duration::from_secs(2))
		{
			stream.progress = Some(now);
			let start = stream
				.pending
				.ceil_char_boundary(stream.pending.len().saturating_sub(4000));
			let tail = stream.pending[start..].to_owned();
			drop(stream);
			self.watcher.progress(tail);
		}
	}
}

/// A command is cancelled if its owning future is dropped, including on worker lease loss.
pub(super) struct Command {
	id: u64,
	start: Instant,
	timeout: Duration,
	output: CommandOutput,
	limit: usize,
	cancel: Cancellation,
	task: JoinHandle<Result<CodingCommandResult, AiError>>,
}

impl Drop for Command {
	/// Tokio otherwise detaches tasks when the owner disappears.
	fn drop(&mut self) {
		self.cancel.cancel();
		self.task.abort();
	}
}

impl Command {
	/// Starts one bounded runner operation. The run signal and command-local stop are independent.
	pub(super) fn start(
		runner: Arc<dyn CodingCommandRunner>,
		text: String,
		timeout: Duration,
		watcher: ToolContext,
		limit: usize,
	) -> Result<Self, AiError> {
		// Each retained task owns pipes and output buffers, even after the process exits.
		if COMMANDS
			.try_with(|r| r.borrow().active.len() >= 32)
			.unwrap_or(false)
		{
			return Err(AiError::new(
				ErrorKind::Tool,
				"Wait for or stop a running command first",
			));
		}
		let id = COMMANDS
			.try_with(|registry| {
				let mut registry = registry.borrow_mut();
				registry.sequence += 1;
				registry.sequence
			})
			.unwrap_or(0);
		let start = Instant::now();
		let deadline = start.checked_add(timeout).ok_or_else(|| {
			AiError::new(ErrorKind::Configuration, "command deadline is out of range")
		})?;
		let output = CommandOutput {
			state: Arc::new(Mutex::new(Stream {
				pending: String::new(),
				last: start,
				streamed: false,
				progress: None,
			})),
			watcher,
		};
		let mut call = output.watcher.call.clone();
		let cancel = Cancellation::new();
		let parent = std::mem::replace(&mut call.cancellation, cancel.clone());
		let sink = output.clone();
		let task = tokio::spawn(async move {
			let run = runner.run_with_output(&text, timeout, &call, sink);
			tokio::select! {
				biased;
				_ = parent.cancelled() => {
					call.cancellation.cancel();
					Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled"))
				},
				_ = call.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "command stopped")),
				result = run => result,
				_ = tokio::time::sleep_until(deadline) => {
					call.cancellation.cancel();
					Err(AiError::new(ErrorKind::Timeout, "command deadline exceeded"))
				},
			}
		});
		Ok(Self {
			id,
			start,
			timeout,
			output,
			limit,
			cancel,
			task,
		})
	}

	/// Direct tool invocations have no owning turn, so they must await a terminal result.
	pub(super) async fn wait(
		&mut self,
		window: Duration,
	) -> Option<Result<CodingCommandResult, AiError>> {
		let result = if self.id == 0 {
			(&mut self.task).await
		} else {
			tokio::time::timeout(window, &mut self.task).await.ok()?
		};
		Some(
			result
				.unwrap_or_else(|_| Err(AiError::new(ErrorKind::Tool, "workspace runner failed"))),
		)
	}

	/// Reports new output once, never replaying streamed text at completion.
	pub(super) fn unseen(&self, result: Option<&CodingCommandResult>) -> String {
		let mut stream = self.output.state.lock().unwrap_or_else(|e| e.into_inner());
		let text = if stream.streamed {
			std::mem::take(&mut stream.pending)
		} else if let Some(result) = result {
			[result.stdout.as_str(), result.stderr.as_str()]
				.into_iter()
				.filter(|s| !s.is_empty())
				.collect::<Vec<_>>()
				.join("\n")
		} else {
			String::new()
		};
		bound_shell_text(&text, self.limit)
	}

	/// Hands the running command back to this turn until a wait or stop claims it.
	pub(super) fn retain(self, skipped: usize) -> String {
		let quiet = self
			.output
			.state
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.last
			.elapsed()
			.as_secs();
		let id = self.id;
		let mut message = format!(
			"Command {id} is still running after {} s. No output for {quiet} s. Time limit {} s.",
			self.start.elapsed().as_secs(),
			self.timeout.as_secs()
		);
		if skipped > 0 {
			message.push_str(&format!(
				" The {skipped} command(s) after it in this call did not run."
			));
		}
		message.push_str(&format!(
			" Use running_command with id {id} and action wait or stop."
		));
		COMMANDS.with(|registry| registry.borrow_mut().active.insert(id, self));
		message
	}
}

/// Follow-up tool automatically installed alongside the native coding shell.
pub(super) struct RunningCommand;

impl Tool for RunningCommand {
	/// Describes the same wait window and optional duration as the TypeScript command tool.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: NAME.into(),
			description: "Wait for new output from a running shell command, or stop it. Wait defaults to 60 seconds.".into(),
			parameters: json!({"type":"object","properties":{"id":{"type":"integer","minimum":1},"action":{"type":"string","enum":["wait","stop"]},"seconds":{"type":["integer","null"],"minimum":5,"maximum":300}},"required":["id","action"],"additionalProperties":false}),
		}
	}

	/// Names the follow-up activity for observers of the coding agent.
	fn title(&self) -> Option<&str> {
		Some("Wait for command")
	}

	/// Exposes command feedback as plain provider text.
	fn text_result(&self) -> bool {
		true
	}

	/// A command number resolves only in the current agent's task-local turn.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let id = arguments["id"].as_u64().unwrap_or_default();
			let seconds = arguments["seconds"].as_u64().unwrap_or(60).clamp(5, 300);
			let stop = arguments["action"] == "stop";
			let Some(mut command) = COMMANDS
				.try_with(|r| r.borrow_mut().active.remove(&id))
				.ok()
				.flatten()
			else {
				return Ok(format!("There is no running command {id}.").into());
			};
			if stop {
				command.cancel.cancel();
			}
			let window = context
				.call
				.timeout(Duration::from_secs(if stop { 10 } else { seconds }));
			let result = command.wait(window).await;
			let elapsed = command.start.elapsed().as_secs();
			let mut status = if stop {
				format!("Stopped command {id} after {elapsed} s.")
			} else {
				match &result {
					Some(Ok(result)) if !result.timed_out => format!(
						"Command {id} exited with code {} after {elapsed} s.",
						result
							.exit_code
							.map_or_else(|| "unknown".into(), |code| code.to_string())
					),
					Some(Err(error)) if error.kind == ErrorKind::Cancelled => {
						return Err(error.clone())
					}
					Some(Err(error)) if error.kind != ErrorKind::Timeout => {
						format!("Command {id} failed in the workspace runner.")
					}
					Some(_) => format!(
						"Command {id} was stopped at its {} s time limit.",
						command.timeout.as_secs()
					),
					None => String::new(),
				}
			};
			let output = command.unseen(result.as_ref().and_then(|value| value.as_ref().ok()));
			if result.is_none() && !stop {
				status = command.retain(0);
			}
			if !output.trim().is_empty() {
				status.push_str("\n\nOutput:\n");
				status.push_str(&output);
			}
			Ok(status.into())
		})
	}

	/// Handles from a previous process cannot be resumed or applied to a later command.
	fn recover<'a>(&'a self, _: Value, _: ToolContext) -> AiFuture<'a, Option<Value>> {
		Box::pin(async {
			Ok(Some(
				"The earlier command is unavailable. Inspect the workspace before retrying.".into(),
			))
		})
	}
}
