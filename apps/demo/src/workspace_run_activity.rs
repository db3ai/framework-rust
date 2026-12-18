//! Host-owned activity files follow the lifetime of actual claimed workspace turns.

use db3_app::ai::{AgentResult, AiError, AiEvent, AiFuture, ErrorKind, QueuedAgentEvent, QueuedAttemptScope, QueuedRun};
use db3_app::db::Database;
use db3_app::media::Media;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::workspace_file_assistant::require_workspace;
use super::workspace_files::{KEY, SCOPE};

struct WorkspaceRunActivity {
	database: Database,
	media: Arc<Media>,
	owner: String,
	workspace: String,
	file: Mutex<File>,
}

/// Opens an exclusive private file only for a trusted claim with current workspace access.
pub(super) async fn open(
	database: &Database,
	media: &Arc<Media>,
	run: &QueuedRun,
) -> Result<Option<Arc<dyn QueuedAttemptScope>>, AiError> {
	let Some(directory) = std::env::var_os("DB3_NOTES_AGENT_ACTIVITY_DIR").filter(|value| !value.is_empty()) else {
		return Ok(None);
	};
	let workspace = run.scope.as_deref().ok_or_else(activity_unavailable)?;
	check_workspace(database, media, &run.user, workspace).await?;
	let attempt = run.attempt.ok_or_else(activity_unavailable)?;
	let name = format!("{}-{attempt}-{}.jsonl", run.id, ulid::Ulid::new());
	let mut options = OpenOptions::new();
	options.write(true).create_new(true);
	#[cfg(unix)]
	{
		use std::os::unix::fs::OpenOptionsExt;
		options.mode(0o600);
	}
	let activity = WorkspaceRunActivity {
		database: database.clone(),
		media: Arc::clone(media),
		owner: run.user.clone(),
		workspace: workspace.into(),
		file: Mutex::new(options.open(Path::new(&directory).join(name)).map_err(|_| activity_unavailable())?),
	};
	activity.record(json!({
		"event": "attempt.opened", "requestId": run.id, "workspaceId": workspace,
		"attempt": attempt, "providerFinalized": run.provider_finalized,
	}))?;
	Ok(Some(Arc::new(activity)))
}

/// Confirms that the actor still owns the workspace and the normal media library is available.
async fn check_workspace(database: &Database, media: &Media, owner: &str, workspace: &str) -> Result<(), AiError> {
	require_workspace(database, Some(owner), Some(workspace)).await?;
	media.library_for(SCOPE, workspace, KEY, "Workspace files").await.map_err(|_| activity_unavailable())?;
	Ok(())
}

/// Returns a bounded diagnostic for failure to record or check workspace activity.
fn activity_unavailable() -> AiError {
	AiError::new(ErrorKind::Persistence, "Workspace activity is unavailable.")
}

impl WorkspaceRunActivity {
	/// Writes one small, selected activity record to the process-owned descriptor.
	fn record(&self, line: Value) -> Result<(), AiError> {
		let mut file = self.file.lock().map_err(|_| activity_unavailable())?;
		serde_json::to_writer(&mut *file, &line).map_err(|_| activity_unavailable())?;
		file.write_all(b"\n").map_err(|_| activity_unavailable())
	}
}

impl QueuedAttemptScope for WorkspaceRunActivity {
	/// Records event names and item identities without private prompts or tool arguments.
	fn observe<'a>(&'a self, event: QueuedAgentEvent<'a>) -> AiFuture<'a, ()> {
		Box::pin(async move {
			let line = match event {
				QueuedAgentEvent::Tool { event, .. } => match event {
					AiEvent::ToolCalling { id, name, .. } => json!({"event":"tool.calling","tool":name,"itemId":id}),
					AiEvent::ToolSuccess { id, name, .. } => json!({"event":"tool.success","tool":name,"itemId":id}),
					AiEvent::ToolError { id, name, .. } => json!({"event":"tool.error","tool":name,"itemId":id}),
					_ => return Ok(()),
				},
				QueuedAgentEvent::Steered(messages) => json!({
					"event":"steering.delivered","keys":messages.iter().map(|message| &message.idempotency_key).collect::<Vec<_>>(),
				}),
				QueuedAgentEvent::MessageCompleted { id, .. } => json!({"event":"message.completed","itemId":id}),
				QueuedAgentEvent::Completed(result) => json!({"event":"run.completed","providerRequests":result.usage.len()}),
				QueuedAgentEvent::Failed(error) => json!({"event":"run.error","code":error.code.as_deref().unwrap_or("agent_failed")}),
			};
			self.record(line)
		})
	}

	/// Checks the saved workspace against current access while the worker still owns this attempt.
	fn complete<'a>(&'a self, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			check_workspace(&self.database, &self.media, &self.owner, &self.workspace).await?;
			self.record(json!({"event":"workspace.checked"}))
		})
	}
}

impl Drop for WorkspaceRunActivity {
	/// Writes the final activity line before the descriptor closes on every exit.
	fn drop(&mut self) {
		let _ = self.record(json!({"event":"attempt.closed"}));
	}
}
