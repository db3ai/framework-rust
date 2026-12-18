//! In-process agent adapters for the same routes offered through app tool discovery.

use std::{future::Future, sync::Arc};

use serde_json::Value;

use crate::apps::{
	RouteCall, RouteCaller, RouteContract, RouteFailure, RouteResult, RouteTool, call_route_tool,
};

use super::{AiError, AiFuture, ErrorKind, Tool, ToolContext, ToolDefinition};

/// Binds selected app route tools to the authenticated actor and scope of an agent call.
/// The caller resolver receives the run's trusted context, and the invoker performs
/// the same admission, authorization, and validation as the HTTP action.
pub fn app_agent_tools<C, F, Fut>(
	tools: Vec<RouteTool>,
	caller: C,
	invoke: F,
	max_text: usize,
) -> Vec<Arc<dyn Tool>>
where
	C: Fn(&ToolContext) -> RouteResult<RouteCaller> + Send + Sync + 'static,
	F: Fn(RouteContract, RouteCall, ToolContext) -> Fut + Send + Sync + 'static,
	Fut: Future<Output = RouteResult<Value>> + Send + 'static,
{
	let caller = Arc::new(caller);
	let invoke = Arc::new(invoke);
	let max_text = if max_text == 0 { 40_000 } else { max_text };
	tools
		.into_iter()
		.map(|entry| {
			Arc::new(AppAgentTool {
				entry,
				caller: caller.clone(),
				invoke: invoke.clone(),
				max_text,
			}) as Arc<dyn Tool>
		})
		.collect()
}

struct AppAgentTool<C, F> {
	entry: RouteTool,
	caller: Arc<C>,
	invoke: Arc<F>,
	max_text: usize,
}

impl<C, F, Fut> Tool for AppAgentTool<C, F>
where
	C: Fn(&ToolContext) -> RouteResult<RouteCaller> + Send + Sync,
	F: Fn(RouteContract, RouteCall, ToolContext) -> Fut + Send + Sync,
	Fut: Future<Output = RouteResult<Value>> + Send,
{
	/// Publishes the same name and argument schema as the described route.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: self.entry.name.clone(),
			description: self.entry.description.clone(),
			parameters: self.entry.input_schema.clone(),
		}
	}

	/// Uses the same title as the route's tool discovery entry.
	fn title(&self) -> Option<&str> {
		Some(&self.entry.annotations.title)
	}

	/// Leaves request parsing and validation to the app route.
	fn validates_own_arguments(&self) -> bool {
		true
	}

	/// Preserves the action's textual receipt, including a refused call.
	fn text_result(&self) -> bool {
		true
	}

	/// Calls the application action with the verified binding and original model input.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let caller = match (self.caller)(&context) {
				Ok(caller) => caller,
				Err(error) => return tool_failure(error),
			};
			let result = call_route_tool(
				&self.entry,
				caller,
				arguments,
				self.max_text,
				|route, call| (self.invoke)(route, call, context),
			)
			.await;
			match result {
				Ok(answer) => Ok(Value::String(answer.text)),
				Err(error) => tool_failure(error),
			}
		})
	}
}

/// Exposes deliberate refusals as agent text and keeps private runtime diagnostics out of the prompt.
fn tool_failure(error: Box<dyn std::error::Error + Send + Sync>) -> Result<Value, AiError> {
	if let Some(refusal) = error.downcast_ref::<RouteFailure>() {
		return Ok(Value::String(refusal.message.clone()));
	}
	if let Some(error) = error.downcast_ref::<AiError>() {
		if matches!(
			error.kind,
			ErrorKind::Cancelled | ErrorKind::Timeout | ErrorKind::Waiting
		) {
			return Err(error.clone());
		}
	}
	Err(AiError::new(
		ErrorKind::Tool,
		"The app route could not be completed.",
	))
}
