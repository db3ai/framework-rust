//! Admission and completion for the two built-in graph calls.

use serde_json::json;
use sqlx::Row;

use super::super::run::routed_failure;
use super::super::values::ReferenceScope;
use super::super::{
	CompiledGraphStep, GraphDefinition, GraphDefinitionError, GraphRunError, GraphStepResult,
	StepStatus,
};
use super::history_events::{append_event, step_label, GraphRunFailure};
use super::worker::{finish_run, load_locked_run, step_results, terminal_run, write_result};
use super::{DurableGraph, PreparedGraph, RunLineage, RunOutcome, Tx};
use crate::flows::{FlowError, Values};

const MAX_FLOW_WAIT_DEPTH: u8 = 8;

/// Identifies the two system blocks backed by an application definition lookup.
pub(super) fn is_flow_call(step: &CompiledGraphStep) -> bool {
	matches!(step.step.r#type.as_str(), "flow.run" | "flow.start")
}

impl DurableGraph {
	/// Validates the graph and its direct child input contracts before the
	/// application saves it. The worker still checks current inputs on use.
	pub async fn check_definition(
		&self,
		definition: GraphDefinition,
	) -> Result<(), GraphDefinitionError> {
		let graph = self.compiler.compile(definition)?;
		let mut failure = GraphDefinitionError::default();
		for step in graph.steps.values().filter(|step| is_flow_call(step)) {
			let Some(name) = step.step.flow.as_deref() else {
				continue;
			};
			let path = format!("steps.{}", step.name);
			if name == graph.definition.name {
				if step.step.r#type == "flow.run" {
					failure.add(format!("{path}.flow"), "a flow cannot wait on itself");
				}
				continue;
			}
			let Ok(child) = self.lookup_child(name).await else {
				failure.add(
					format!("{path}.flow"),
					format!("cannot resolve flow {name:?}"),
				);
				continue;
			};
			for key in step
				.step
				.config
				.keys()
				.filter(|key| !child.inputs.contains_key(*key))
			{
				failure.add(
					format!("{path}.config.{key}"),
					format!("{name} has no input {key:?}"),
				);
			}
			for (key, field) in &child.inputs {
				if field.required && field.default.is_none() && !step.step.config.contains_key(key)
				{
					failure.add(
						format!("{path}.config.{key}"),
						format!("{name} needs {key:?}"),
					);
				}
			}
		}
		if failure.issues.is_empty() {
			Ok(())
		} else {
			Err(failure)
		}
	}

	/// Resolves only definitions from the configured application catalogue.
	async fn lookup_child(&self, name: &str) -> Result<GraphDefinition, FlowError> {
		let resolve = self.resolve_flow.as_ref().ok_or(FlowError::Missing)?;
		let definition = resolve(name.into()).await?;
		if definition.name != name {
			return Err(FlowError::Definition(
				"resolved child name does not match".into(),
			));
		}
		Ok(definition)
	}

	/// Evaluates call inputs and looks up source before the worker acquires SQL locks.
	pub(super) async fn prepare_child(
		&self,
		step: &CompiledGraphStep,
		scope: &ReferenceScope<'_>,
		depth: u8,
	) -> Result<(PreparedGraph, Option<u8>), GraphRunError> {
		let wait_depth = if step.step.r#type == "flow.run" {
			let next = depth.saturating_add(1);
			if next >= MAX_FLOW_WAIT_DEPTH {
				return Err(GraphRunError::Step(format!(
					"Flows may wait on other flows at most {MAX_FLOW_WAIT_DEPTH} deep."
				)));
			}
			Some(next)
		} else {
			None
		};
		let name = step.step.flow.as_deref().ok_or(GraphRunError::Failed)?;
		let input = step
			.step
			.config
			.iter()
			.map(|(key, value)| Ok((key.clone(), scope.resolve(value, false)?)))
			.collect::<Result<Values, GraphRunError>>()?;
		let definition = self
			.lookup_child(name)
			.await
			.map_err(|_| GraphRunError::Failed)?;
		let prepared = self
			.prepare(definition, input)
			.map_err(|_| GraphRunError::Failed)?;
		Ok((prepared, wait_depth))
	}

	/// Admits the child and any awaited link together. A detached call returns
	/// the accepted run ID. The scheduler owns the waiting step from this point.
	pub(super) async fn start_child(
		&self,
		tx: &mut Tx<'_>,
		parent_id: &str,
		step: &CompiledGraphStep,
		prepared: PreparedGraph,
		wait_depth: Option<u8>,
	) -> Result<Option<GraphStepResult>, FlowError> {
		let id = ulid::Ulid::new().to_string();
		let label = step_label(step);
		let child_name = &prepared.graph.definition.name;
		let lineage = if let Some(wait_depth) = wait_depth {
			sqlx::query("UPDATE db3_flow_graph_steps SET state='waiting',nested_run_id=?,updated_at=UTC_TIMESTAMP(6) WHERE run_id=? AND name=?")
				.bind(&id).bind(parent_id).bind(&step.name).execute(&mut **tx).await?;
			append_event(
				tx,
				parent_id,
				Some(&step.name),
				"step.waiting",
				&format!("{label} is waiting for {child_name}."),
				None,
			)
			.await?;
			append_event(
				tx,
				parent_id,
				Some(&step.name),
				"nested.started",
				&format!("{label} started {child_name}."),
				Some(json!({"childRunId":id})),
			)
			.await?;
			RunLineage {
				parent: Some((parent_id, &step.name)),
				wait_depth,
				..Default::default()
			}
		} else {
			RunLineage::default()
		};
		let outcome = self.insert_run(tx, &id, prepared, lineage).await?;
		self.finish_tree(tx, &id, outcome).await?;
		Ok(wait_depth.is_none().then(|| GraphStepResult {
			status: StepStatus::Completed,
			exit: None,
			output: Some(Values::from([("runId".into(), json!(id))])),
		}))
	}

	/// Moves terminal outcomes up waiting links in one commit. A finishing
	/// child locks its ancestors. Admission only writes newly allocated children.
	pub(super) async fn finish_tree(
		&self,
		tx: &mut Tx<'_>,
		id: &str,
		mut outcome: Option<RunOutcome>,
	) -> Result<(), FlowError> {
		let mut id = id.to_owned();
		while let Some(finished) = outcome {
			finish_run(tx, &id, &finished).await?;
			let row = sqlx::query(
				"SELECT CAST(parent_run_id AS CHAR CHARACTER SET utf8mb4) AS parent_run_id,
					CAST(parent_step AS CHAR CHARACTER SET utf8mb4) AS parent_step
					FROM db3_flow_graph_runs WHERE id=? FOR UPDATE",
			)
			.bind(&id)
			.fetch_one(&mut **tx)
			.await?;
			let Some(parent_id) = row.try_get::<Option<String>, _>("parent_run_id")? else {
				return Ok(());
			};
			let name: String = row.try_get("parent_step")?;
			let snapshot = load_locked_run(tx, &parent_id).await?;
			let waiting = snapshot.steps.get(&name).is_some_and(|step| {
				step.result.status == StepStatus::Waiting
					&& step.nested_run_id.as_deref() == Some(id.as_str())
			});
			if terminal_run(&snapshot.status) || !waiting {
				return Ok(());
			}
			let graph = self.compile_source(&snapshot.source)?;
			let step = graph.steps.get(&name).ok_or(FlowError::Missing)?;
			let child_id = std::mem::replace(&mut id, parent_id);
			let diagnostic = finished.as_ref().err().map(GraphRunFailure::from);
			let label = step_label(step);
			let (kind, message) = diagnostic.as_ref().map_or_else(
				|| ("nested.completed", format!("{label} finished.")),
				|error| {
					(
						"nested.failed",
						format!("{label} failed: {}", error.message),
					)
				},
			);
			append_event(
				tx,
				&id,
				Some(&name),
				kind,
				&message,
				Some(json!({"childRunId":child_id})),
			)
			.await?;
			let result = match finished {
				Ok(output) => GraphStepResult {
					status: StepStatus::Completed,
					exit: None,
					output: Some(output),
				},
				Err(error) if step.has_error_edge() => routed_failure(error),
				Err(error) => {
					write_result(
						tx,
						&id,
						&name,
						&StepStatus::Failed.empty(),
						diagnostic.as_ref(),
					)
					.await?;
					outcome = Some(Err(error));
					continue;
				}
			};
			write_result(tx, &id, &name, &result, diagnostic.as_ref()).await?;
			let mut states = step_results(snapshot.steps);
			states.insert(name, result);
			outcome = self
				.advance(tx, &id, &graph, &snapshot.input, states)
				.await?;
		}
		Ok(())
	}
}
