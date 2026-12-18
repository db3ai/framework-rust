//! Uses the workspace's described memo actions in a durable assistant run.

use std::{
	collections::BTreeMap,
	sync::{Arc, Weak},
};

use db3_app::{
	ai::{Agent, AgentOptions, AiError, ErrorKind, ToolContext, app_agent_tools},
	apps::{PluginOptions, Plugins, RouteActor, RouteCaller, RouteFailure, RouteResult},
};
use serde_json::{Map, json};

use super::{
	DemoServices,
	workspace_api::{invoke_workspace_tool, memo_routes, select_workspace_memo_tools},
};

pub(super) const NAME: &str = "WorkspaceMemoAssistant";

/// Binds the app's declared memo actions to the verified actor of each queued turn.
pub(super) fn agent(services: &Arc<DemoServices>) -> Result<Agent, AiError> {
	let entries = select_workspace_memo_tools(&memo_routes())
		.map_err(|error| AiError::new(ErrorKind::Configuration, error.to_string()))?;
	let host = Arc::downgrade(services);
	let tools = app_agent_tools(
		entries,
		caller,
		move |route, call, _| {
			let host = host.clone();
			async move {
				let unavailable = || RouteFailure::new(503, "Application is unavailable.");
				let services = host.upgrade().ok_or_else(unavailable)?;
				let runtime = services
					.runtime
					.get()
					.and_then(Weak::upgrade)
					.ok_or_else(unavailable)?;
				let _permit = runtime.enter().map_err(|_| unavailable())?;
				let plugins = Plugins::new(Arc::clone(&runtime), PluginOptions::default());
				invoke_workspace_tool(&services, &plugins, route, call).await
			}
		},
		0,
	);
	Ok(Agent::new(
		Arc::clone(&services.ai),
		NAME,
		"Help the person manage this Notes workspace memo. Read the memo using its tool. Replace it only when the person asks.",
		tools,
		AgentOptions::default(),
	)?
	.with_providers(services.assistant_providers.clone()))
}

/// Uses only identity and scope saved with the admitted run to bind the route.
fn caller(context: &ToolContext) -> RouteResult<RouteCaller> {
	let (Some(id), Some(workspace)) = (&context.call.user, &context.call.scope) else {
		return Err(RouteFailure::new(404, "Workspace not found.").into());
	};
	Ok(RouteCaller {
		actor: RouteActor {
			id: id.clone(),
			reason: None,
			attributes: Map::from_iter([("via".into(), json!("agent"))]),
		},
		params: BTreeMap::from([("organization".into(), workspace.clone())]),
	})
}
