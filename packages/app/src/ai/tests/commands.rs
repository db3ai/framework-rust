//! Command receipts, incremental output, cancellation and ownership across turns.

use super::*;
use crate::ai::running_command::{scoped, RunningCommand};
use std::time::Duration;
use tokio::sync::Notify;

/// A local workspace operation with a deterministic completion gate.
#[derive(Default)]
struct Runner {
	release: Notify,
	executions: AtomicUsize,
	finished: AtomicUsize,
}

struct Execution<'a>(&'a Runner);
impl Drop for Execution<'_> {
	/// Records both normal completion and cancellation of the underlying operation.
	fn drop(&mut self) {
		self.0.finished.fetch_add(1, Ordering::SeqCst);
	}
}

impl CodingCommandRunner for Runner {
	/// Returns two independently bounded streams for a short command.
	fn run<'a>(
		&'a self,
		_: &'a str,
		_: Duration,
		_: &'a CallContext,
	) -> AiFuture<'a, CodingCommandResult> {
		Box::pin(async {
			Ok(CodingCommandResult {
				stdout: "abcdefghijkl".into(),
				stderr: "ABCDEFGHIJKL".into(),
				exit_code: Some(0),
				timed_out: false,
			})
		})
	}

	/// Holds a build until the test releases it, including on thread switches.
	fn run_with_output<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		context: &'a CallContext,
		output: CommandOutput,
	) -> AiFuture<'a, CodingCommandResult> {
		Box::pin(async move {
			self.executions.fetch_add(1, Ordering::SeqCst);
			let _guard = Execution(self);
			if command == "build" {
				output.write("started");
				self.release.notified().await;
				output.write("finished");
			}
			self.run(command, timeout, context).await
		})
	}
}

/// Creates a shell with short check-ins for deterministic tests.
fn shell(runner: Arc<Runner>, limit: usize) -> CodingShell {
	CodingShell::new(
		runner,
		CodingShellOptions {
			max_output_length: limit,
			..Default::default()
		},
	)
	.unwrap()
	.with_check_in(Duration::from_millis(25))
}

/// Allocates independent request cancellation for each tool execution.
fn context() -> ToolContext {
	ToolContext {
		call_id: "shell-42".into(),
		call: CallContext::default(),
	}
}

/// Check actual Responses requests and replies, including omitted limits.
#[tokio::test]
async fn response_wire_echoes_only_the_requested_output_limit() {
	for requested in [None, Some(4), Some(5), Some(8), Some(400)] {
		let count = Arc::new(AtomicUsize::new(0));
		let calls = count.clone();
		let server = Server::start(move |request| {
			let body:Value=serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
			let mut response=completion("done");
			if calls.fetch_add(1,Ordering::SeqCst)==0 {
				assert!(body["tools"].as_array().unwrap().iter().any(|tool|tool["name"]=="running_command"));
				let mut action=json!({"commands":["short"]});
				if let Some(limit)=requested {action["max_output_length"]=json!(limit);}
				response["output_text"]=Value::Null;
				response["output"]=json!([{"type":"shell_call","call_id":"shell-42","status":"completed","action":action}]);
			} else {
				let output=body["input"].as_array().unwrap().iter().find(|item|item["type"]=="shell_call_output").unwrap();
				assert_eq!(output["call_id"],"shell-42");
				assert_eq!(output.get("max_output_length"), requested.map(|n|json!(n)).as_ref());
				let size=requested.unwrap_or(8).min(8);
				for (key,stream) in [("stdout","abcdefghijkl"),("stderr","ABCDEFGHIJKL")] {
					assert_eq!(output["output"][0][key],format!("{}\n… {} characters omitted …\n{}",&stream[..size/2],12-size,&stream[12-size/2..]));
				}
			}
			(200,"application/json".into(),response.to_string())
		}).await;
		let agent = Agent::new(
			ai(vec![provider(&server, "openai", ApiStyle::Responses)]),
			"coder",
			"Run a command",
			vec![Arc::new(shell(Arc::default(), 8))],
			AgentOptions::default(),
		)
		.unwrap();
		assert_eq!(
			agent
				.run("short", CallContext::default())
				.await
				.unwrap()
				.text,
			"done"
		);
		assert_eq!(count.load(Ordering::SeqCst), 2);
	}
}

/// A check-in is not a timeout. Only the owner can retrieve the remaining output once.
#[tokio::test]
async fn waiting_is_scoped_and_does_not_replay_output_or_skip_ahead() {
	let runner = Arc::new(Runner::default());
	let tool = shell(runner.clone(), 100);
	scoped(async {
		let receipt = tool
			.execute(json!({"commands":["build","skipped"]}), context())
			.await
			.unwrap();
		assert_eq!(receipt["output"][0]["stdout"], "started");
		assert!(receipt["output"][0]["stderr"]
			.as_str()
			.unwrap()
			.contains("1 command(s)"));
		assert_eq!(runner.executions.load(Ordering::SeqCst), 1);
		let wait = json!({"id":1,"action":"wait","seconds":5});
		let foreign = scoped(RunningCommand.execute(wait.clone(), context()))
			.await
			.unwrap();
		assert!(foreign.as_str().unwrap().contains("no running command"));
		runner.release.notify_one();
		let result = RunningCommand
			.execute(wait.clone(), context())
			.await
			.unwrap();
		let text = result.as_str().unwrap();
		assert!(
			text.contains("exited with code 0")
				&& text.ends_with("finished")
				&& !text.contains("started")
		);
		assert_eq!(
			RunningCommand.execute(wait, context()).await.unwrap(),
			foreign
		);
	})
	.await;
}

/// Stopping one command leaves siblings running until the owner closes its turn.
#[tokio::test]
async fn stop_and_turn_cleanup_drop_all_workspace_operations() {
	let runner = Arc::new(Runner::default());
	let tool = shell(runner.clone(), 100);
	scoped(async {
		for _ in 0..2 {
			tool.execute(json!({"commands":["build"]}), context())
				.await
				.unwrap();
		}
		let result = RunningCommand
			.execute(json!({"id":1,"action":"stop"}), context())
			.await
			.unwrap();
		assert!(result.as_str().unwrap().starts_with("Stopped command 1"));
		assert_eq!(runner.finished.load(Ordering::SeqCst), 1);
	})
	.await;
	assert_eq!(runner.finished.load(Ordering::SeqCst), 2);
}

/// A runner cannot extend the run deadline or outlive a cancelled request.
#[tokio::test]
async fn hard_deadline_and_parent_cancellation_end_a_silent_runner() {
	let runner = Arc::new(Runner::default());
	let tool = shell(runner.clone(), 100);
	let mut watcher = context();
	watcher.call.deadline = Some(std::time::Instant::now() + Duration::from_millis(60));
	let result = tool
		.execute(json!({"commands":["build","skipped"]}), watcher)
		.await
		.unwrap();
	assert_eq!(result["output"][0]["outcome"]["type"], "timeout");
	assert_eq!(runner.executions.load(Ordering::SeqCst), 1);
	let watcher = context();
	let cancel = watcher.call.cancellation.clone();
	scoped(async {
		tool.execute(json!({"commands":["build"]}), watcher)
			.await
			.unwrap();
		cancel.cancel();
		let error = RunningCommand
			.execute(json!({"id":1,"action":"wait"}), context())
			.await
			.unwrap_err();
		assert_eq!(error.kind, ErrorKind::Cancelled);
	})
	.await;
	assert_eq!(runner.finished.load(Ordering::SeqCst), 2);
}
