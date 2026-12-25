//! Notes gateway to an operator-supplied workspace command runner.

use std::{path::PathBuf, process::Stdio, time::Duration};

use db3_app::ai::{
	AiError, AiFuture, CallContext, CodingCommandResult, CodingCommandRunner, CommandOutput,
	ErrorKind,
};
use tokio::{
	io::{AsyncRead, AsyncReadExt},
	process::Command,
};

const MAX_STREAM_BYTES: usize = 1_000_000;

/// Finds the operator's runner executable without using model input or PATH resolution.
pub(super) fn runner() -> Option<PathBuf> {
	std::env::var("DB3_NOTES_SHELL_RUNNER")
		.ok()
		.and_then(|path| (!path.trim().is_empty()).then(|| PathBuf::from(path.trim())))
}

pub(super) struct WorkspaceCommand {
	root: PathBuf,
	executable: PathBuf,
}

impl WorkspaceCommand {
	/// Binds an explicit executable to the workspace directory selected by the operator.
	pub(super) fn new(root: PathBuf, executable: PathBuf) -> Result<Self, AiError> {
		if !executable.is_absolute() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"DB3_NOTES_SHELL_RUNNER must name an absolute executable path",
			));
		}
		Ok(Self { root, executable })
	}
}

impl CodingCommandRunner for WorkspaceCommand {
	/// Runs the gateway with a single command argument and without the app's credential environment.
	fn run<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		_context: &'a CallContext,
	) -> AiFuture<'a, CodingCommandResult> {
		self.launch(command, timeout, None)
	}

	/// Forwards output from the trusted gateway to the owning coding turn.
	fn run_with_output<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		_context: &'a CallContext,
		output: CommandOutput,
	) -> AiFuture<'a, CodingCommandResult> {
		self.launch(command, timeout, Some(output))
	}
}

/// A distinct group keeps cancellation away from the web server and other workers.
#[cfg(unix)]
struct CommandGroup(nix::unistd::Pid);

#[cfg(unix)]
impl Drop for CommandGroup {
	/// Terminate the workspace process group on timeout, task cancellation or normal exit.
	fn drop(&mut self) {
		let _ = nix::sys::signal::killpg(self.0, nix::sys::signal::Signal::SIGKILL);
	}
}

impl WorkspaceCommand {
	/// Runs one isolated gateway, draining both pipes concurrently until completion.
	fn launch<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		output: Option<CommandOutput>,
	) -> AiFuture<'a, CodingCommandResult> {
		Box::pin(async move {
			let mut process = Command::new(&self.executable);
			#[cfg(unix)]
			process.process_group(0);
			let mut child = process
				.arg(command)
				.current_dir(&self.root)
				.env_clear()
				.env("PATH", std::env::var_os("PATH").unwrap_or_default())
				.stdin(Stdio::null())
				.stdout(Stdio::piped())
				.stderr(Stdio::piped())
				.kill_on_drop(true)
				.spawn()
				.map_err(runner_error)?;

			#[cfg(unix)]
			let _group = child
				.id()
				.and_then(|id| i32::try_from(id).ok())
				.filter(|id| *id > 0)
				.map(|id| CommandGroup(nix::unistd::Pid::from_raw(id)));
			let stdout = child.stdout.take().expect("runner stdout is piped");
			let stderr = child.stderr.take().expect("runner stderr is piped");
			let mut outcome = Box::pin(async {
				match tokio::time::timeout(timeout, child.wait()).await {
					Ok(status) => Ok((status?.code(), false)),
					Err(_) => {
						child.kill().await?;
						Ok((None, true))
					}
				}
			});
			let mut captured_stdout = Vec::new();
			let mut captured_stderr = Vec::new();
			let mut drain = Box::pin(async {
				tokio::try_join!(
					drain_stream(stdout, &mut captured_stdout, output.as_ref()),
					drain_stream(stderr, &mut captured_stderr, output.as_ref())
				)
			});
			let (exit_code, timed_out) = tokio::select! {
				status = &mut outcome => {
					// Close residual pipes when a runner exits before one of its descendants.
					if let Ok(captured) = tokio::time::timeout(Duration::from_secs(1), &mut drain).await {
						captured.map_err(runner_error)?;
					}
					status.map_err(runner_error)?
				}
				captured = &mut drain => {
					captured.map_err(runner_error)?;
					outcome.await.map_err(runner_error)?
				}
			};
			drop(drain);
			Ok(CodingCommandResult {
				stdout: String::from_utf8_lossy(&captured_stdout).into_owned(),
				stderr: String::from_utf8_lossy(&captured_stderr).into_owned(),
				exit_code,
				timed_out,
			})
		})
	}
}

/// Drains a child pipe with a fixed bound on retained output.
async fn drain_stream(
	mut pipe: impl AsyncRead + Unpin,
	data: &mut Vec<u8>,
	output: Option<&CommandOutput>,
) -> std::io::Result<()> {
	let mut chunk = [0; 8192];
	let mut pending = Vec::new();
	loop {
		let count = pipe.read(&mut chunk).await?;
		if let Some(sink) = output {
			pending.extend_from_slice(&chunk[..count]);
			let mut end = pending.len();
			if count != 0 {
				let mut rest = pending.as_slice();
				while let Err(error) = std::str::from_utf8(rest) {
					let Some(length) = error.error_len() else {
						end -= rest.len() - error.valid_up_to();
						break;
					};
					rest = &rest[error.valid_up_to() + length..];
				}
			}
			sink.write(&String::from_utf8_lossy(&pending[..end]));
			pending.drain(..end);
		}
		if count == 0 {
			return Ok(());
		}
		let take = count.min(MAX_STREAM_BYTES - data.len());
		data.extend_from_slice(&chunk[..take]);
	}
}

/// Keeps operating-system diagnostics outside the provider's prompt.
fn runner_error(_error: std::io::Error) -> AiError {
	AiError::new(
		ErrorKind::Tool,
		"The workspace runner could not complete the command.",
	)
}
