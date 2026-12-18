//! Notes gateway to an operator-supplied workspace command runner.

use std::{path::PathBuf, process::Stdio, time::Duration};

use db3_app::ai::{
	AiError, AiFuture, CallContext, CodingCommandResult, CodingCommandRunner, ErrorKind,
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
		Box::pin(async move {
			let mut child = Command::new(&self.executable)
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
					drain_stream(stdout, &mut captured_stdout),
					drain_stream(stderr, &mut captured_stderr)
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
async fn drain_stream(mut pipe: impl AsyncRead + Unpin, data: &mut Vec<u8>) -> std::io::Result<()> {
	let mut chunk = [0; 8192];
	loop {
		let count = pipe.read(&mut chunk).await?;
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
