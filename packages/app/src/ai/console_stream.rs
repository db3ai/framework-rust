//! Shared NDJSON projection for a live, durable agent run from a trusted console.

use super::store::RunLease;
use super::{Agent, AgentResult, AiError, AiEvent, CallContext, ErrorKind, InputItem, TokenUsage, CONTEXT_LIMIT_EXCEEDED_CODE};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Receives one complete JSON event in the order observed by the console.
pub type ConsoleEventSink = Arc<dyn Fn(Value) + Send + Sync>;

#[derive(Default)]
struct ConsoleState {
	conversation: Option<String>,
	request: Option<String>,
	tools: HashMap<String, String>,
	saw_delta: bool,
}

impl Agent {
	/// Runs one tracked conversation and projects provider activity as the portable console stream.
	/// The caller owns the output transport and cancels the context if it can no longer write.
	pub async fn stream_console(
		mut self,
		prompt: String,
		mut context: CallContext,
		emit: ConsoleEventSink,
	) -> Result<AgentResult, AiError> {
		if self.ai().store().is_none() {
			let message = "The console requires a durable AI store.";
			emit(console_run_error(
				None,
				None,
				"agent_startup_failed",
				message,
			));
			return Err(AiError::new(ErrorKind::Configuration, message));
		}
		self.enable_console_stream();
		let state = Arc::new(Mutex::new(ConsoleState::default()));
		let (instructions, model, tools) = self.console_metadata();
		let tools = Arc::new(tools);
		let observe = Arc::clone(&state);
		let writer = Arc::clone(&emit);
		let definitions = Arc::clone(&tools);
		let other = context.events.take();
		context.events = Some(Arc::new(move |event| {
			if let Some(other) = &other {
				other(event.clone());
			}
			if let Some(frame) = observe.lock().unwrap().event(event, &definitions) {
				writer(frame);
			}
		}));

		let writer = Arc::clone(&emit);
		let admitted = Arc::clone(&state);
		let saved_prompt = prompt.clone();
		let admission = move |lease: &RunLease, history: Option<&[InputItem]>| {
			let conversation = &lease.conversation_id;
			let request = &lease.request_id;
			{
				let mut ids = admitted.lock().unwrap();
				ids.conversation = Some(conversation.clone());
				ids.request = Some(request.clone());
			}
			let mut definitions: Vec<_> = tools.values().collect();
			definitions.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
			writer(
				json!({"type":"conversation.created","conversationId":conversation,
				"aiRequestId":request,"traceId":request,"toolDefinitions":definitions}),
			);
			let user_message = format!("{request}:user");
			writer(
				json!({"type":"message.created","id":user_message,"role":"user",
				"content":saved_prompt,"createdAt":timestamp()}),
			);
			if let Some(history) = history {
				writer(
					json!({"type":"prompt.context","id":format!("{request}:prompt"),"aiRequestId":request,
					"traceId":request,"model":model,"userMessageId":user_message,"createdAt":timestamp(),
					"messages":prompt_messages(&instructions, history)}),
				);
			}
		};
		let result = self.run_observed(prompt, context, Some(&admission)).await;
		let state = state.lock().unwrap();
		match &result {
			Ok(result) => {
				if !state.saw_delta && !result.text.is_empty() {
					emit(json!({"type":"text.delta","delta":result.text}));
				}
				let request = state
					.request
					.as_ref()
					.expect("a completed durable run has an admitted request");
				let id = format!("{request}:assistant");
				let citations = super::conversation_snapshot::display_citations(&id, &result.citations, &result.file_citations);
				emit(json!({"type":"message.completed","id":id,"role":"assistant",
					"content":result.text,"citations":citations,"createdAt":timestamp()}));
				emit(
					json!({"type":"run.completed","conversationId":state.conversation,"aiRequestId":request,
					"traceId":request,"usage":console_usage(&result.usage),"creditCost":result.credit_cost,"finalOutput":result.text}),
				);
			}
			Err(error) => {
				let (code, message) = match error.kind {
					_ if error.is_context_limit_exceeded() => (
						CONTEXT_LIMIT_EXCEEDED_CODE,
						"The agent could not complete this run.",
					),
					ErrorKind::Ownership => (
						"conversation_unavailable",
						"AI conversation is unavailable.",
					),
					ErrorKind::Conflict => (
						"conversation_busy",
						"The conversation already has an active run.",
					),
					ErrorKind::Cancelled => ("agent_cancelled", "The agent run was stopped."),
					ErrorKind::Timeout => ("agent_timeout", "The agent run timed out."),
					_ => (
						"agent_run_failed",
						"The agent could not complete the request.",
					),
				};
				emit(console_run_error(
					state.conversation.as_deref(),
					state.request.as_deref(),
					code,
					message,
				));
			}
		}
		result
	}
}

impl ConsoleState {
	/// Translates real runner events and pairs each tool event with its stable call identity.
	fn event(&mut self, event: AiEvent, tools: &HashMap<String, Value>) -> Option<Value> {
		Some(match event {
			AiEvent::ContextChanged { context } => json!({"type":"context.changed","context":context}),
			AiEvent::TextDelta { delta } => {
				self.saw_delta |= !delta.is_empty();
				json!({"type":"text.delta","delta":delta})
			}
			AiEvent::ToolCalling {
				id,
				name,
				arguments,
			} => {
				self.tools.insert(id.clone(), name.clone());
				json!({"type":"tool.calling","id":id,"toolName":name,"arguments":arguments,"toolDefinition":tools.get(&name)})
			}
			AiEvent::ToolSuccess { id, name, result } => {
				self.tools.remove(&id);
				json!({"type":"tool.success","id":id,"toolName":name,"result":result})
			}
			AiEvent::ToolError { id, name, error: _ } => {
				self.tools.remove(&id);
				json!({"type":"tool.error","id":id,"toolName":name,"error":{"message":"The tool could not complete the request."}})
			}
			AiEvent::ToolProgress { id, message } => {
				let name = self.tools.get(&id)?;
				json!({"type":"tool.progress","id":id,"toolName":name,"progress":{"id":id,"message":message,"createdAt":timestamp()}})
			}
			_ => return None,
		})
	}
}

/// Encodes a terminal console error before or after durable admission.
pub fn console_run_error(
	conversation: Option<&str>,
	request: Option<&str>,
	code: &str,
	message: &str,
) -> Value {
	json!({"type":"run.error","conversationId":conversation,"aiRequestId":request,"traceId":request,
		"error":{"code":code,"message":message}})
}

/// Produces the timestamp shape used by live message and tool events.
fn timestamp() -> String {
	chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Projects the trusted prompt and saved input history into readable text items.
fn prompt_messages(instructions: &str, history: &[InputItem]) -> Vec<Value> {
	let mut messages = Vec::with_capacity(history.len() + 1);
	if !instructions.is_empty() {
		messages.push(json!({"role":"system","content":instructions}));
	}
	messages.extend(history.iter().filter_map(|item| match item {
		InputItem::Message { role, content }
		| InputItem::AttributedMessage { role, content, .. } => {
			Some(json!({"role":role,"content":content}))
		}
		InputItem::ToolCall {
			id,
			name,
			arguments,
		} => Some(json!({"role":"tool",
			"content":format!("Tool call: {name}\nCall ID: {id}\nArguments:\n{arguments}")})),
		InputItem::ApplyPatchCall { id, operation } => Some(json!({"role":"tool",
			"content":format!("Tool call: apply_patch\nCall ID: {id}\nArguments:\n{operation}")})),
		InputItem::ShellCall { id, action } => Some(json!({"role":"tool",
			"content":format!("Tool call: shell\nCall ID: {id}\nArguments:\n{action}")})),
		InputItem::ToolResult { id, output } => Some(json!({"role":"tool",
			"content":format!("Tool result\nCall ID: {id}\nOutput:\n{output}")})),
		InputItem::ToolTextResult { id, text } => Some(json!({"role":"tool",
			"content":format!("Tool result\nCall ID: {id}\nOutput:\n{text}")})),
		_ => None,
	}));
	messages
}

/// Totals observed counts across provider turns while preserving an unknown dimension.
fn console_usage(items: &[TokenUsage]) -> Value {
	/// Sums one known dimension and bounds the result to an exact JSON integer.
	fn total(items: &[TokenUsage], metric: impl Fn(&TokenUsage) -> Option<u64>) -> Option<u64> {
		const MAX_SAFE: u64 = (1 << 53) - 1;
		items
			.iter()
			.filter_map(metric)
			.filter(|value| *value <= MAX_SAFE)
			.reduce(|sum, count| (sum + count).min(MAX_SAFE))
	}
	json!({"requests":items.len(),"inputTokens":total(items, |item|item.input_tokens),
		"outputTokens":total(items, |item|item.output_tokens),"totalTokens":total(items, |item|item.total_tokens),
		"reasoningTokens":total(items, |item|item.reasoning_tokens),"cachedTokens":total(items, |item|item.cached_tokens),
		"cacheWriteTokens":total(items, |item|item.cache_write_tokens)})
}
