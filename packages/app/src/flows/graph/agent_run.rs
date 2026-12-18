//! File-defined agents as ordinary durable graph blocks.

use std::collections::BTreeMap;
use std::future::Future;

use serde_json::{json, Map, Value};

use super::{GraphBlock, GraphBlockResult, GraphLogLevel, GraphRunError, GraphStepContext};
use crate::ai::{Agent, AiError, CallContext, StructuredSchema, INVALID_AGENT_OUTPUT_CODE};
use crate::flows::{ValueDefinition, ValueDefinitions, ValueKind, Values};

/// The portable workflow block type used for a registered agent.
pub const AGENT_RUN_BLOCK_TYPE: &str = "agent.run";

/// Selects a named app-owned agent and runs it using its ordinary provider and tool bindings.
pub fn agent_run_block<F, Fut>(bind: F) -> GraphBlock
where
	F: Fn(String, Map<String, Value>) -> Fut + Send + Sync + 'static,
	Fut: Future<Output = Result<Agent, AiError>> + Send + 'static,
{
	let mut message = field(
		ValueKind::String,
		true,
		"What to ask, usually with references.",
	);
	message.editor = Some(json!({"rows":3}));
	let mut block = GraphBlock::function(
		AGENT_RUN_BLOCK_TYPE,
		"Run agent",
		ValueDefinitions::from([("message".into(), message)]),
		ValueDefinitions::new(),
	);
	block.description = Some("Asks an agent from db3/agents; with returns, it answers in fields and can choose the exit.".into());
	block.config = ValueDefinitions::from([
		(
			"agent".into(),
			field(
				ValueKind::String,
				true,
				"Agent name, its folder in db3/agents.",
			),
		),
		(
			"returns".into(),
			field(
				ValueKind::Object,
				false,
				"Fields the agent answers with: a scalar type or a list of allowed words.",
			),
		),
		(
			"exitOn".into(),
			field(
				ValueKind::String,
				false,
				"The returns field whose allowed words define the exits.",
			),
		),
		(
			"context".into(),
			field(
				ValueKind::Object,
				false,
				"Values for the agent's {{context.x}} placeholders.",
			),
		),
	]);
	block
		.with_outputs_for(agent_outputs)
		.with_exits_for(agent_exits)
		.with_context_runner(move |input, config, step| {
			let selected = bind(
				config["agent"].as_str().unwrap_or_default().into(),
				placeholders(&config, &step),
			);
			async move { run_agent(selected.await, input, config, step).await }
		})
}

/// A reply field is a typed scalar or a string restricted to declared words.
struct ReturnField {
	kind: ValueKind,
	words: Vec<String>,
}

/// Declares inspector and compiler metadata for one portable field.
fn field(kind: ValueKind, required: bool, description: &str) -> ValueDefinition {
	ValueDefinition {
		r#type: kind,
		required,
		default: None,
		description: (!description.is_empty()).then(|| description.into()),
		editor: None,
	}
}

/// Parses the authored output contract without calling the selected agent.
fn returns(config: &Values) -> Result<Option<BTreeMap<String, ReturnField>>, String> {
	let Some(value) = config.get("returns").filter(|value| !value.is_null()) else {
		return Ok(None);
	};
	let object = value
		.as_object()
		.filter(|object| !object.is_empty())
		.ok_or_else(|| "returns lists the fields the agent answers with".to_owned())?;
	object
		.iter()
		.map(|(name, value)| {
			let parsed = match value.as_str() {
				Some("string") => Some(ReturnField {
					kind: ValueKind::String,
					words: Vec::new(),
				}),
				Some("number") => Some(ReturnField {
					kind: ValueKind::Number,
					words: Vec::new(),
				}),
				Some("boolean") => Some(ReturnField {
					kind: ValueKind::Boolean,
					words: Vec::new(),
				}),
				_ => enum_words(value).map(|words| ReturnField {
					kind: ValueKind::String,
					words,
				}),
			};
			parsed.map(|field| (name.clone(), field)).ok_or_else(|| {
				format!("returns.{name} is a string, number, boolean or list of lower-case words")
			})
		})
		.collect::<Result<BTreeMap<_, _>, _>>()
		.map(Some)
}

/// Checks that each declared exit word can appear unchanged in a flow edge.
fn enum_words(value: &Value) -> Option<Vec<String>> {
	let words = value
		.as_array()?
		.iter()
		.map(|value| {
			let word = value.as_str()?;
			let mut bytes = word.bytes();
			(bytes.next()?.is_ascii_lowercase()
				&& bytes
					.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'))
			.then(|| word.to_owned())
		})
		.collect::<Option<Vec<_>>>()?;
	(!words.is_empty()).then_some(words)
}

/// Supplies the compiler with the fields produced by the chosen reply mode.
fn agent_outputs(config: &Values) -> Result<ValueDefinitions, String> {
	Ok(match returns(config)? {
		Some(fields) => fields
			.into_iter()
			.map(|(name, item)| (name, field(item.kind, true, "")))
			.collect(),
		None => ValueDefinitions::from([("text".into(), field(ValueKind::String, true, ""))]),
	})
}

/// Restricts branch selection to the authored enumeration identified by exitOn.
fn agent_exits(config: &Values) -> Result<Vec<String>, String> {
	let Some(value) = config.get("exitOn") else {
		return Ok(Vec::new());
	};
	let error = || "exitOn names a returns field given as a list of words".into();
	let name = value.as_str().ok_or_else(error)?;
	let mut fields = returns(config)?.unwrap_or_default();
	fields
		.remove(name)
		.map(|item| item.words)
		.filter(|words| !words.is_empty())
		.ok_or_else(error)
}

/// Sends a strict object schema for the final model reply.
fn answer_schema(fields: &BTreeMap<String, ReturnField>) -> StructuredSchema {
	let properties = fields
		.iter()
		.map(|(name, field)| {
			let declaration = if field.words.is_empty() {
				json!({"type":field.kind})
			} else {
				json!({"type":"string","enum":field.words})
			};
			(name.clone(), declaration)
		})
		.collect::<Map<_, _>>();
	StructuredSchema {
		name: "flow_step_answer".into(),
		schema: json!({"type":"object","properties":properties,"required":fields.keys().collect::<Vec<_>>(),"additionalProperties":false}),
	}
}

/// Keeps human identity and conversation selection outside authored prompt placeholders.
fn placeholders(config: &Values, step: &GraphStepContext) -> Map<String, Value> {
	let mut values = config
		.get("context")
		.and_then(Value::as_object)
		.cloned()
		.unwrap_or_default();
	for key in [
		"user",
		"scope",
		"conversationId",
		"parentAiRequestId",
		"flowRunId",
	] {
		values.remove(key);
	}
	if let Some(id) = &step.run_id {
		values.insert("scope".into(), json!(id));
		values.insert("flowRunId".into(), json!(id));
	}
	values
}

/// Runs one private conversation and maps the final reply to the compiled step result.
async fn run_agent(
	selected: Result<Agent, AiError>,
	input: Values,
	config: Values,
	step: GraphStepContext,
) -> Result<GraphBlockResult, GraphRunError> {
	let mut agent = selected
		.map_err(|_| GraphRunError::Step("The selected workflow agent is unavailable.".into()))?;
	let fields = returns(&config).map_err(|_| {
		GraphRunError::Step("The workflow agent returns configuration is invalid.".into())
	})?;
	if let Some(fields) = &fields {
		agent = agent
			.with_output_schema(answer_schema(fields))
			.map_err(|_| GraphRunError::Failed)?;
	}
	let message = input["message"]
		.as_str()
		.ok_or(GraphRunError::Failed)?
		.to_owned();
	let scope = step
		.run_id
		.clone()
		.unwrap_or_else(|| ulid::Ulid::new().to_string());
	let context = CallContext::for_workflow(scope, step.cancellation.clone());
	let (reply, receipt) = agent.run_with_receipt(message, context.clone()).await;
	if reply.is_ok()
		|| reply
			.as_ref()
			.is_err_and(|error| error.code.as_deref() == Some(INVALID_AGENT_OUTPUT_CODE))
	{
		if let (Some((conversation, request)), Some(store)) = (receipt, agent.ai().store()) {
			let usage = store.run_cost_summary(&request, &context).await.ok();
			step.log(
				GraphLogLevel::Info,
				format!("{} answered.", config["agent"].as_str().unwrap_or_default()),
				Some(
					json!({"conversationId":conversation,"costUSD":usage.and_then(|cost| cost.complete_cost_usd)}),
				),
			)
			.await?;
		}
	}
	let reply = reply.map_err(|error| {
		if error.code.as_deref() == Some(INVALID_AGENT_OUTPUT_CODE) {
			GraphRunError::Step("The agent reply did not match its declared fields.".into())
		} else {
			GraphRunError::Step("The workflow agent could not complete its reply.".into())
		}
	})?;
	if fields.is_none() {
		return Ok(GraphBlockResult {
			exit: None,
			output: Values::from([("text".into(), json!(reply.text))]),
		});
	}
	let output: Values = serde_json::from_str(&reply.text).map_err(|_| GraphRunError::Failed)?;
	let exit = config
		.get("exitOn")
		.and_then(Value::as_str)
		.and_then(|key| output.get(key))
		.and_then(Value::as_str)
		.map(str::to_owned);
	Ok(GraphBlockResult { exit, output })
}
