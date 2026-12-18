//! Connects the Notes memo route declarations to their published reference and agent tools.

use std::{collections::BTreeMap, sync::Arc};

use db3_app::apps::{
	ActionDefinition, AppDefinition, AppError, OpenApiInfo, OpenApiOptions, PluginError,
	PluginOptions, Plugins, RouteActor, RouteCall, RouteCaller, RouteContract, RouteFailure,
	RouteInput, RouteMcpOptions, RouteResult, RouteRisk, RouteTool, RouteToolOptions,
	RuntimeSession, read_route_request, route_mcp, route_open_api, route_reference_for_routes,
	route_tools,
};
use db3_app::http::{Method, Request, Response, Router, path_parameters};
use serde_json::{Map, Value, json};

use super::{
	DemoResult, DemoServices,
	provider_routes::{error, response},
	workspace_memo_input as memo_input, workspaces,
};

pub(super) const MCP_PATH: &str = "/api/note-workspaces/mcp";

/// Supplies the two actual workspace memo routes to the router and its reference.
pub(super) fn memo_routes() -> Vec<RouteContract> {
	let params = json!({"type":"object","properties":{"organization":{"type":"string"}},"required":["organization"]});
	let body = json!({
		"type":"object", "additionalProperties":false, "required":["text"],
		"properties":{"text":{"type":"string","maxLength":4096,"description":"At most 4096 UTF-8 bytes."}}
	});
	let query = json!({
		"type":"object", "properties": {
			"limit":{"type":"string", "pattern":memo_input::LINE_PATTERN},
			"start":{"type":"string", "pattern":memo_input::LINE_PATTERN}
		}
	});
	let input = RouteInput::default().with_params(params, memo_input::scope);
	[
		(
			Method::Get,
			"Read the workspace memo.",
			RouteRisk::Private,
			input.clone().with_query(query, memo_input::window),
		),
		(
			Method::Put,
			"Replace the workspace memo.",
			RouteRisk::Change,
			input.with_body(body, memo_input::body).with_secret_input(true),
		),
	]
	.into_iter()
	.map(|(method, summary, risk, input)| RouteContract {
		app_id: workspaces::PLUGIN.to_owned(),
		method,
		path: "/workspaces/:organization/memo".into(),
		summary: Some(summary.into()),
		risk: Some(risk),
		status: None,
		input,
		upload: None,
		download: false,
	})
	.collect()
}

/// Selects the same scoped memo tools for the external endpoint and the workspace agent.
pub(super) fn select_workspace_memo_tools(
	entries: &[RouteContract],
) -> Result<Vec<RouteTool>, AppError> {
	route_tools(
		entries,
		RouteToolOptions {
			risks: Some(&[RouteRisk::Private, RouteRisk::Change]),
			fixed: &["organization"],
			include: None,
		},
	)
}

/// Registers the documented memo actions with framework admission and scoped activation.
pub(super) fn add_memo_actions(feature: &mut AppDefinition) -> DemoResult {
	for contract in memo_routes() {
		let route = contract.clone();
		feature.actions.push(ActionDefinition::described(
			contract,
			move |request, host| {
				let route = route.clone();
				async move { Ok(serve_workspace_route(&request, &host, route).await) }
			},
		)?);
	}
	Ok(())
}

/// Gets the signed-in visitor and passes the HTTP request to the same route invoked by tools.
async fn serve_workspace_route(
	request: &Request,
	host: &db3_app::App,
	route: RouteContract,
) -> Response {
	let Some(services) = host.provided::<DemoServices>() else {
		return error(503, "Application is unavailable.");
	};
	let caller = match workspace_route_caller(&services, request, host).await {
		Ok(caller) => caller,
		Err(failure) => return error(failure.status, &failure.message),
	};
	let Some(runtime) = services.runtime.get().and_then(std::sync::Weak::upgrade) else {
		return error(503, "Application is unavailable.");
	};
	let plugins = Plugins::new(runtime, PluginOptions::default());
	let result = async {
		admit_workspace_action(&plugins, &caller).await?;
		let call = read_route_request(request, caller, route.method == Method::Put)?;
		execute_workspace_route(&services, route, call).await
	}
	.await;
	match result {
		Ok(value) => response(200, value),
		Err(failure) => workspaces::workspace_error(failure),
	}
}

/// Binds a signed-in viewer to the actual path captured by the framework router.
pub(super) async fn workspace_route_caller(
	services: &DemoServices,
	request: &Request,
	host: &db3_app::App,
) -> Result<RouteCaller, RouteFailure> {
	let actor = services
		.viewer(request)
		.await
		.map_err(|_| RouteFailure::new(500, "The request could not be completed."))?
		.ok_or_else(|| RouteFailure::new(401, "Please sign in."))?;
	Ok(RouteCaller {
		actor: RouteActor {
			id: actor.id,
			reason: None,
			attributes: Map::new(),
		},
		params: path_parameters(host).map_or_else(BTreeMap::new, |params| (*params).clone()),
	})
}

/// Publishes the route reference and mounts the opted-in tool endpoint.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	runtime: Arc<RuntimeSession>,
	plugins: Arc<Plugins>,
	origin: &str,
) -> DemoResult {
	let mut entries = memo_routes();
	entries.push(super::workspace_upload::contract()?);
	entries.push(super::workspace_download::contract());
	entries.extend(super::workspace_disk_upload::contracts()?);
	let workspace = std::env::var("DB3_NOTES_MCP_WORKSPACE")
		.ok()
		.filter(|workspace| ulid::Ulid::from_string(workspace).is_ok());
	let tools = if workspace.is_some() {
		select_workspace_memo_tools(&entries)?
	} else {
		Vec::new()
	};
	let spec = route_open_api(
		&entries,
		OpenApiOptions {
			info: OpenApiInfo {
				title: "Notes Workspace API",
				version: "1",
				description: "",
			},
			mount: "",
			tools: &tools,
			tag: None,
		},
	);
	let markdown = route_reference_for_routes(&spec, &entries, "", "");
	let json = spec.to_string();
	router.route(
		Method::Get,
		"/api/note-workspaces/openapi.json",
		move |_, _| {
			let json = json.clone();
			async move { Ok(Response::json(200, json.into_bytes())) }
		},
	)?;
	router.route(
		Method::Get,
		"/api/note-workspaces/reference.md",
		move |_, _| {
			let markdown = markdown.clone();
			async move {
				let mut response = Response::text(200, markdown);
				response
					.headers
					.insert("content-type".into(), "text/markdown; charset=utf-8".into());
				Ok(response)
			}
		},
	)?;
	if let Some(workspace) = workspace {
		let workspace = Arc::new(workspace);
		let options = Arc::new(RouteMcpOptions {
			origin: origin.to_owned(),
			tools,
			max_text: 0,
			instructions: None,
			server_info: json!({"name":"notes-workspace","title":"Notes Workspace","version":"1"}),
		});
		for method in [Method::Get, Method::Post] {
			let (services, runtime, plugins, workspace, options) = (
				services.clone(),
				runtime.clone(),
				plugins.clone(),
				workspace.clone(),
				options.clone(),
			);
			router.route(method, MCP_PATH, move |request, _| {
				let (services, runtime, plugins, workspace, options) = (
					services.clone(),
					runtime.clone(),
					plugins.clone(),
					workspace.clone(),
					options.clone(),
				);
				async move {
					let Ok(_permit) = runtime.enter() else {
						return Ok(error(503, "Application is unavailable."));
					};
					let authority = services.clone();
					let checked = authorize(&authority, &request, &workspace);
					let result = route_mcp(
						&request,
						&options,
						|_| checked,
						|route, call| async move {
							invoke_workspace_tool(&services, &plugins, route, call).await
						},
					)
					.await;
					Ok(result)
				}
			})?;
		}
	}
	Ok(())
}

/// Uses the app's owner and activation checks for both tool transports.
pub(super) async fn invoke_workspace_tool(
	services: &DemoServices,
	plugins: &Plugins,
	route: RouteContract,
	call: RouteCall,
) -> RouteResult<Value> {
	admit_workspace_action(plugins, &call.caller).await?;
	execute_workspace_route(services, route, call).await
}

/// Applies the described feature's activation gate using only the raw path binding.
async fn admit_workspace_action(plugins: &Plugins, caller: &RouteCaller) -> RouteResult<()> {
	let result = workspaces::require_memo_plugin(
		plugins,
		caller.params.get("organization").map(String::as_str),
	)
	.await;
	match result {
		Err(failure)
			if matches!(
				failure.downcast_ref::<PluginError>(),
				Some(PluginError::Unavailable)
			) =>
		{
			Err(RouteFailure::new(404, "App is unavailable.").into())
		}
		result => result,
	}
}

/// Decodes the same inputs for HTTP and tools before applying the memo's data access rules.
async fn execute_workspace_route(
	services: &DemoServices,
	route: RouteContract,
	call: RouteCall,
) -> RouteResult<Value> {
	let input = route.input.parse(call)?;
	let id = input
		.params
		.as_ref()
		.and_then(|params| params["organization"].as_str());
	let actor = &input.caller.actor.id;
	let id = workspaces::require_workspace(&services.database, id, actor).await?;
	let text = workspaces::workspace_memo_value(
		&services.database,
		id,
		actor,
		route.method,
		input.body.unwrap_or_default(),
	)
	.await?;
	let text = if route.method == Method::Get {
		memo_input::render_window(text, &input.query.unwrap_or_default())
	} else {
		text
	};
	Ok(json!({ "text": text }))
}

/// Verifies a bearer session and binds its workspace before tool admission.
async fn authorize(
	services: &DemoServices,
	request: &Request,
	workspace: &str,
) -> RouteResult<RouteCaller> {
	let mut authorization = request
		.headers
		.get("authorization")
		.map_or("", String::as_str)
		.split_whitespace();
	let rejected = || RouteFailure::new(401, "Please sign in.");
	if !authorization
		.next()
		.is_some_and(|scheme| scheme.eq_ignore_ascii_case("Bearer"))
	{
		return Err(rejected().into());
	}
	let token = authorization
		.next()
		.filter(|_| authorization.next().is_none())
		.ok_or_else(rejected)?;
	let address = request.remote_address.map(|address| address.to_string());
	let identity = services
		.auth
		.authenticate_token_with_usage(token, address.as_deref())
		.await?
		.ok_or_else(rejected)?;
	if !workspaces::workspace_owned(&services.database, workspace, &identity.id).await? {
		return Err(RouteFailure::new(403, "Workspace access is required.").into());
	}
	Ok(RouteCaller {
		actor: RouteActor {
			id: identity.id,
			reason: None,
			attributes: Map::new(),
		},
		params: BTreeMap::from([("organization".into(), workspace.to_owned())]),
	})
}
