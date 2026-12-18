//! Durable sequential flow state, logs, retry, and original/latest replay.
#[path = "../../testing/mod.rs"]
mod support;
use db3_app::flows::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use support::{with_database, TestResult};

/// Builds a required one-field string input/output contract.
fn text_schema() -> ValueDefinitions {
	BTreeMap::from([("text".into(), ValueDefinition::required(ValueKind::String))])
}
/// Builds a real function-backed text workflow with stable source identities.
fn definition() -> FlowDefinition {
	let first = ulid::Ulid::new().to_string();
	let second = ulid::Ulid::new().to_string();
	FlowDefinition {
		schema_version: 1,
		id: ulid::Ulid::new().to_string(),
		name: "Text".into(),
		description: None,
		inputs: text_schema(),
		outputs: text_schema(),
		blocks: vec![
			BlockInstance {
				id: first.clone(),
				r#type: "text.normalize".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: None,
			},
			BlockInstance {
				id: second.clone(),
				r#type: "text.uppercase".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: None,
			},
		],
		connections: vec![Connection {
			id: ulid::Ulid::new().to_string(),
			source_block_id: first,
			source_port: "text".into(),
			target_block_id: second,
			target_port: "text".into(),
		}],
	}
}
/// Removes the operation-owned project directory even if a test assertion panics.
struct Directory(std::path::PathBuf);
impl Drop for Directory {
	/// Deletes only the uniquely generated flow-test definition root.
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

/// Runs real blocks, records boundaries/logs, and distinguishes original from latest replay.
#[tokio::test]
async fn durable_flow_round_trip_replay_and_failed_step() -> TestResult {
	with_database("flows", |database| async move {
		Flows::install(&database).await?;
		let directory =
			Directory(std::env::temp_dir().join(format!("db3-flow-{}", ulid::Ulid::new())));
		let store = Arc::new(FileDefinitionStore::new(&directory.0).await?);
		let registry = Arc::new(BlockRegistry::default());
		registry.register(BlockDefinition::new(
			"text.normalize",
			text_schema(),
			text_schema(),
			|mut input, context| async move {
				let text = input["text"].as_str().unwrap().trim().to_owned();
				context
					.log("info", "Normalize input", json!({"characters":text.len()}))
					.await?;
				if text.is_empty() {
					return Err(FlowError::Block("blank input".into()));
				}
				input.insert("text".into(), json!(text));
				Ok(input)
			},
		))?;
		registry.register(BlockDefinition::new(
			"text.uppercase",
			text_schema(),
			text_schema(),
			|mut input, _| async move {
				input.insert(
					"text".into(),
					json!(input["text"].as_str().unwrap().to_uppercase()),
				);
				Ok(input)
			},
		))?;
		let source = definition();
		let stored = store.save(source.clone(), None).await?;
		assert!(store.save(source.clone(), None).await.is_err());
		let flows = Flows::new(
			database.clone(),
			Arc::clone(&store) as Arc<dyn FlowDefinitionStore>,
			registry,
		);
		let run = flows
			.start(
				&source.id,
				BTreeMap::from([("text".into(), json!(" hello "))]),
			)
			.await?;
		let run = flows.run_inline(&run.id).await?;
		assert_eq!(run.status, "succeeded");
		assert_eq!(run.output.as_ref().unwrap()["text"], "HELLO");
		let events = flows.events(&run.id).await?;
		assert_eq!(
			events
				.iter()
				.filter(|event| event["kind"] == "step.completed")
				.count(),
			2
		);
		assert!(events.iter().any(|event| event["kind"] == "info"));
		let mut changed = source.clone();
		changed.blocks.remove(1);
		changed.connections.clear();
		store.save(changed, Some(&stored.revision)).await?;
		let original = flows.replay(&run.id, false, None).await?;
		assert_eq!(
			flows.run_inline(&original.id).await?.output.unwrap()["text"],
			"HELLO"
		);
		let latest = flows.replay(&run.id, true, None).await?;
		assert_eq!(
			flows.run_inline(&latest.id).await?.output.unwrap()["text"],
			"hello"
		);
		let failed = flows
			.start(&source.id, BTreeMap::from([("text".into(), json!("   "))]))
			.await?;
		let failed = flows.run_inline(&failed.id).await?;
		assert_eq!(failed.status, "failed");
		let attempts: u32 =
			sqlx::query_scalar("SELECT attempts FROM db3_flow_steps WHERE run_id=? AND position=0")
				.bind(&failed.id)
				.fetch_one(database.pool())
				.await?;
		assert_eq!(attempts, 3);
		Ok(())
	})
	.await
}

/// Nested execution uses immutable child snapshots, preserving original/latest replay semantics.
#[tokio::test]
async fn nested_snapshots_survive_child_definition_edits() -> TestResult {
	with_database("flow_nested", |database| async move {
		Flows::install(&database).await?;
		let directory =
			Directory(std::env::temp_dir().join(format!("db3-flow-{}", ulid::Ulid::new())));
		let store = Arc::new(FileDefinitionStore::new(&directory.0).await?);
		let registry = Arc::new(BlockRegistry::default());
		registry.register(BlockDefinition::new(
			"text.normalize",
			text_schema(),
			text_schema(),
			|mut input, _| async move {
				input.insert("text".into(), json!(input["text"].as_str().unwrap().trim()));
				Ok(input)
			},
		))?;
		registry.register(BlockDefinition::new(
			"text.uppercase",
			text_schema(),
			text_schema(),
			|mut input, _| async move {
				input.insert(
					"text".into(),
					json!(input["text"].as_str().unwrap().to_uppercase()),
				);
				Ok(input)
			},
		))?;
		let child = definition();
		let stored_child = store.save(child.clone(), None).await?;
		let parent = FlowDefinition {
			schema_version: 1,
			id: ulid::Ulid::new().to_string(),
			name: "Parent".into(),
			description: None,
			inputs: text_schema(),
			outputs: text_schema(),
			blocks: vec![BlockInstance {
				id: ulid::Ulid::new().to_string(),
				r#type: "flow.subflow".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: Some(child.id.clone()),
			}],
			connections: vec![],
		};
		store.save(parent.clone(), None).await?;
		let flows = Flows::new(
			database.clone(),
			Arc::clone(&store) as Arc<dyn FlowDefinitionStore>,
			registry,
		);
		let run = flows
			.start(
				&parent.id,
				BTreeMap::from([("text".into(), json!(" hello "))]),
			)
			.await?;
		assert_eq!(
			flows.run_inline(&run.id).await?.output.unwrap()["text"],
			"HELLO"
		);
		let mut changed = child;
		changed.blocks.remove(1);
		changed.connections.clear();
		store.save(changed, Some(&stored_child.revision)).await?;
		let original = flows.replay(&run.id, false, None).await?;
		assert_eq!(
			flows.run_inline(&original.id).await?.output.unwrap()["text"],
			"HELLO"
		);
		let latest = flows.replay(&run.id, true, None).await?;
		assert_eq!(
			flows.run_inline(&latest.id).await?.output.unwrap()["text"],
			"hello"
		);
		let children: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM db3_flow_runs WHERE parent_step_id IS NOT NULL",
		)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(children, 3);
		Ok(())
	})
	.await
}

/// The existing queue executes each durable block once and terminal idempotency prevents replay.
#[tokio::test]
async fn queue_workers_execute_durable_flow_boundaries() -> TestResult {
	use db3_app::apps::{AppDefinition, AppManager, AppManifest, AppPath, Apps, JobDefinition};
	use db3_app::db::migrations::MigrationPolicy;
	use db3_app::queue::{HandlerRegistry, ProcessStatus, Queue, Worker, WorkerOptions};
	use db3_app::{App, AppOptions};
	with_database("flow_queue", |database| async move {
		let mut app = AppDefinition::new(AppManifest::new("workflow", "Workflow", "1.0.0")?);
		app.jobs.push(JobDefinition::new("step", 1));
		let manager = AppManager::new(database.clone(), Apps::new(vec![app])?);
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		Flows::install(&database).await?;
		manager
			.install("workflow", MigrationPolicy::default())
			.await?;
		let runtime = manager.start_runtime().await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let directory =
			Directory(std::env::temp_dir().join(format!("db3-flow-{}", ulid::Ulid::new())));
		let store = Arc::new(FileDefinitionStore::new(&directory.0).await?);
		let registry = Arc::new(BlockRegistry::default());
		registry.register(BlockDefinition::new(
			"text.normalize",
			text_schema(),
			text_schema(),
			|input, _| async move { Ok(input) },
		))?;
		registry.register(BlockDefinition::new(
			"text.uppercase",
			text_schema(),
			text_schema(),
			|mut input, _| async move {
				input.insert(
					"text".into(),
					json!(input["text"].as_str().unwrap().to_uppercase()),
				);
				Ok(input)
			},
		))?;
		let source = definition();
		store.save(source.clone(), None).await?;
		let flows = Arc::new(
			Flows::new(
				database.clone(),
				Arc::clone(&store) as Arc<dyn FlowDefinitionStore>,
				registry,
			)
			.with_queue(
				Arc::clone(&queue),
				AppPath::new("workflow")?,
				"workflow.step",
			),
		);
		let mut handlers = HandlerRegistry::new();
		flows.register_handler(&mut handlers)?;
		let host = Arc::new(App::new(AppOptions::default())?);
		let worker = Worker::new(
			(*queue).clone(),
			Arc::clone(&host),
			handlers,
			WorkerOptions {
				queues: vec!["flows".into()],
				..Default::default()
			},
		)?;
		let run = flows
			.start(
				&source.id,
				BTreeMap::from([("text".into(), json!("queued"))]),
			)
			.await?;
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(flows.run(&run.id).await?.position, 1);
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(flows.run(&run.id).await?.output.unwrap()["text"], "QUEUED");
		assert_eq!(flows.reconcile().await?, 0);
		assert!(worker.run_once().await?.is_none());
		// Nested children release the parent's worker slot and run as independent jobs.
		let parent = FlowDefinition {
			schema_version: 1,
			id: ulid::Ulid::new().to_string(),
			name: "Queued parent".into(),
			description: None,
			inputs: text_schema(),
			outputs: text_schema(),
			blocks: vec![BlockInstance {
				id: ulid::Ulid::new().to_string(),
				r#type: "flow.subflow".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: Some(source.id.clone()),
			}],
			connections: vec![],
		};
		store.save(parent.clone(), None).await?;
		let nested = flows
			.start(
				&parent.id,
				BTreeMap::from([("text".into(), json!("nested"))]),
			)
			.await?;
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Deferred
		);
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		tokio::time::sleep(std::time::Duration::from_millis(270)).await;
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(
			flows.run(&nested.id).await?.output.unwrap()["text"],
			"NESTED"
		);
		runtime.close().await?;
		host.close().await?;
		Ok(())
	})
	.await
}
