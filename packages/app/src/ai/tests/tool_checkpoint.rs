//! Incremental canonical checkpoints must not suspend a concurrent tool that owns the same conversation row.
use super::*;
use serde_json::{json, Value};

/// Coordinates actual SQL contention; one tool owns the row while a second tool finishes and requests a canonical checkpoint.
struct CheckpointTool {
	database: db3_app::db::Database,
	locked: Arc<tokio::sync::Notify>,
	slow: bool,
}
impl Tool for CheckpointTool {
	/// Declares two separate bounded application capabilities without model-controlled SQL or scope identifiers.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: if self.slow {
				"save_owned_row"
			} else {
				"read_ready"
			}
			.into(),
			description: "Synthetic actual SQL checkpoint regression".into(),
			parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
		}
	}
	/// Yields while holding the genuine conversation row, proving the agent must continue polling this future during another result's checkpoint.
	fn execute<'a>(&'a self, _input: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			if !self.slow {
				self.locked.notified().await;
				return Ok(json!({"ready":true}));
			}
			let mut transaction =
				self.database.pool().begin().await.map_err(|_| {
					AiError::new(ErrorKind::Persistence, "fixture transaction failed")
				})?;
			sqlx::query("SELECT id FROM db3_ai_conversations WHERE id=? FOR UPDATE")
				.bind(&context.call.conversation_id)
				.fetch_one(&mut *transaction)
				.await
				.map_err(|_| {
					AiError::new(ErrorKind::Persistence, "fixture conversation lock failed")
				})?;
			self.locked.notify_one();
			tokio::time::sleep(Duration::from_millis(150)).await;
			sqlx::query("INSERT INTO tool_checkpoint_marks(id) VALUES(?)")
				.bind(&context.call_id)
				.execute(&mut *transaction)
				.await
				.map_err(|_| AiError::new(ErrorKind::Persistence, "fixture domain write failed"))?;
			transaction
				.commit()
				.await
				.map_err(|_| AiError::new(ErrorKind::Persistence, "fixture commit failed"))?;
			Ok(json!({"saved":true}))
		})
	}
}

/// Only external model choices are synthetic; both tools, SQL ownership and canonical result writes use the actual framework.
struct CheckpointProvider(Arc<AtomicUsize>);
impl Provider for CheckpointProvider {
	/// Uses one local test provider identity.
	fn id(&self) -> &str {
		"checkpoint-fixture"
	}
	/// Uses an explicit synthetic text model with no ambient credentials.
	fn model(&self) -> &str {
		"fixture-model"
	}
	/// Requests a contended writer and a quick read together, then verifies both incrementally retained results reached the next turn.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			let turn = self.0.fetch_add(1, Ordering::SeqCst);
			let calls = if turn == 0 {
				vec![
					ToolCall {
						id: "owned-write".into(),
						name: "save_owned_row".into(),
						arguments: json!({}),
					},
					ToolCall {
						id: "quick-read".into(),
						name: "read_ready".into(),
						arguments: json!({}),
					},
				]
			} else {
				let results = request
					.input
					.iter()
					.filter_map(|item| match item {
						InputItem::ToolResult { id, output } => Some((id, output)),
						_ => None,
					})
					.collect::<Vec<_>>();
				assert_eq!(results.len(), 2);
				assert_eq!(results[0].0, "quick-read");
				assert_eq!(results[0].1["ready"], true);
				assert_eq!(results[1].0, "owned-write");
				assert_eq!(results[1].1["saved"], true);
				vec![]
			};
			Ok(ProviderResponse {
				hosted_calls: vec![],
				citations: vec![],
				file_citations: vec![],
				text: if calls.is_empty() {
					"Both actual results are saved.".into()
				} else {
					String::new()
				},
				tool_calls: calls,
				model: self.model().into(),
				provider_response_id: None,
				usage: TokenUsage::default(),
			})
		})
	}
}

/// A quick completed tool checkpoints while an unfinished writer progresses to commit, without a process, detached task or lost incremental result.
#[tokio::test]
async fn canonical_tool_checkpoint_does_not_suspend_other_sql_owning_tool() -> TestResult {
	with_database("ai_tool_poll", |database| async move {
		let store = Arc::new(AiStore::new(database.clone()));
		store.install().await?;
		sqlx::query("CREATE TABLE tool_checkpoint_marks(id VARCHAR(64) PRIMARY KEY)")
			.execute(database.pool())
			.await?;
		let calls = Arc::new(AtomicUsize::new(0));
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(CheckpointProvider(calls.clone()))],
			store: Some(store.clone()),
			..Default::default()
		})?);
		let locked = Arc::new(tokio::sync::Notify::new());
		let tools: Vec<Arc<dyn Tool>> = vec![
			Arc::new(CheckpointTool {
				database: database.clone(),
				locked: locked.clone(),
				slow: true,
			}),
			Arc::new(CheckpointTool {
				database: database.clone(),
				locked,
				slow: false,
			}),
		];
		let agent = Agent::new(
			ai,
			"checkpoint-agent",
			"Retain both actual tool results",
			tools,
			AgentOptions {
				max_parallel_tools: 2,
				tool_timeout: Duration::from_secs(2),
				..Default::default()
			},
		)?;
		let result = tokio::time::timeout(
			Duration::from_secs(4),
			agent.run("Run both independent tools", context("alice")),
		)
		.await??;
		assert_eq!(result.text, "Both actual results are saved.");
		assert_eq!(calls.load(Ordering::SeqCst), 2);
		let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tool_checkpoint_marks")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(rows, 1);
		let messages = store
			.messages(
				result.conversation_id.as_deref().unwrap(),
				&context("alice"),
				None,
				100,
			)
			.await?;
		let results = messages
			.iter()
			.filter_map(|message| match &message.item {
				InputItem::ToolResult { id, .. } => Some(id.as_str()),
				_ => None,
			})
			.collect::<Vec<_>>();
		assert_eq!(results, vec!["quick-read", "owned-write"]);
		Ok(())
	})
	.await
}
