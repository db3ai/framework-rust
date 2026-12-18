//! Described download of a managed file from a single owned workspace.

use db3_app::{
	App,
	apps::{
		ActionDefinition, AppError, RouteContract, RouteFailure, RouteInput, RouteRisk,
		send_route_file,
	},
	http::{Method, StreamingRequest, StreamingResponse},
};
use serde_json::json;

use super::{
	DemoServices,
	provider_routes::error,
	workspace_api::workspace_route_caller,
	workspace_files::{KEY, SCOPE},
	workspaces,
};

/// Shares the private download's path and inputs with the published reference.
pub(super) fn contract() -> RouteContract {
	let mut input = RouteInput::default();
	input.params = Some(json!({
		"type":"object",
		"required":["organization","file"],
		"properties":{"organization":{"type":"string"},"file":{"type":"string"}}
	}));
	RouteContract {
		app_id: workspaces::PLUGIN.into(),
		method: Method::Get,
		path: "/workspaces/:organization/files/:file".into(),
		summary: Some("Read a private workspace file or its versions.".into()),
		risk: Some(RouteRisk::Private),
		status: None,
		input,
		upload: None,
		download: true,
	}
}

/// Adds the stream to the same installed lifecycle and plugin gate as the memo actions.
pub(super) fn action() -> Result<ActionDefinition, AppError> {
	let route = contract();
	ActionDefinition::described_stream(route.clone(), None, move |request, host| {
		let route = route.clone();
		async move { Ok(download(request, &host, route).await) }
	})
}

/// Authenticates the workspace session before asking the route adapter to resolve its library.
async fn download(
	request: StreamingRequest,
	host: &App,
	route: RouteContract,
) -> StreamingResponse {
	let Some(services) = host.provided::<DemoServices>() else {
		return StreamingResponse::buffered(error(503, "Application is unavailable."));
	};
	let caller = match workspace_route_caller(&services, &request.metadata, host).await {
		Ok(caller) => caller,
		Err(failure) => {
			return StreamingResponse::buffered(error(failure.status, &failure.message));
		}
	};
	let services = services.as_ref();
	send_route_file(
		&request.metadata,
		&route,
		caller,
		&services.media,
		|args| async move {
			let workspace = args
				.params
				.as_ref()
				.and_then(|params| params["organization"].as_str());
			let workspace =
				workspaces::require_workspace(&services.database, workspace, &args.caller.actor.id)
					.await?;
			services
				.media
				.find_library(SCOPE, workspace, KEY)
				.await?
				.ok_or_else(|| RouteFailure::new(404, "That file is no longer available.").into())
		},
	)
	.await
	.unwrap_or_else(|failure| StreamingResponse::buffered(workspaces::workspace_error(failure)))
}
