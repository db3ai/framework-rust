//! Serves browser bundles admitted by the current Notes runtime.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use db3_app::apps::{
	BrowserAsset, PluginOptions, PluginScope, Plugins, PublishedClient, RuntimeSession,
};
use db3_app::http::{Method, Response, Router, path_parameters};
use serde_json::json;

use super::{
	DemoApplication, DemoResult, DemoServices,
	provider_routes::{error, response},
	workspaces::workspace_owned,
};

const WORKSPACE_ASSETS: &str = "/assets/workspace-app-clients/";

/// Holds the runtime generation and the host's plugin access policy.
struct FeatureClients {
	services: Arc<DemoServices>,
	runtime: Arc<RuntimeSession>,
	plugins: Plugins,
	global: Vec<PublishedClient>,
}

/// Selects the feature contribution served by an authenticated route.
enum ClientRoute {
	Navigation,
	Catalogue,
	Asset {
		resource: BrowserAsset,
		scoped_app: Option<String>,
	},
}

/// Mounts the Notes feature panel and its viewer-authorized browser catalogue.
pub(super) fn mount(router: &mut Router, app: &DemoApplication) -> DemoResult {
	let clients = Arc::new(FeatureClients {
		services: Arc::clone(&app.services),
		runtime: Arc::clone(&app.runtime),
		plugins: Plugins::new(Arc::clone(&app.runtime), PluginOptions::default()),
		global: app.runtime.active_apps().browser_clients(),
	});
	for (path, workspace, operation) in [
		("/api/app-clients", false, ClientRoute::Catalogue),
		("/api/app-navigation", false, ClientRoute::Navigation),
		(
			"/api/note-workspaces/:organization/app-clients",
			true,
			ClientRoute::Catalogue,
		),
		(
			"/api/note-workspaces/:organization/app-navigation",
			true,
			ClientRoute::Navigation,
		),
	] {
		mount_client_route(router, &clients, path, workspace, operation)?;
	}
	for client in &clients.global {
		for asset in &client.assets {
			mount_client_route(
				router,
				&clients,
				&asset.path,
				false,
				ClientRoute::Asset {
					resource: asset.clone(),
					scoped_app: None,
				},
			)?;
		}
	}
	let root = format!("{WORKSPACE_ASSETS}:organization/");
	for client in app.runtime.active_apps().scoped_browser_clients(&root) {
		for asset in client.assets {
			let path = asset.path.clone();
			mount_client_route(
				router,
				&clients,
				&path,
				true,
				ClientRoute::Asset {
					resource: asset,
					scoped_app: Some(client.id.clone()),
				},
			)?;
		}
	}
	for (route, kind, bytes) in [
		(
			"/notes/features.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/notes/features.html").as_slice(),
		),
		(
			"/notes/features.css",
			"text/css; charset=utf-8",
			include_bytes!("../assets/notes/features.css").as_slice(),
		),
		(
			"/notes/features.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/notes/features.mjs").as_slice(),
		),
	] {
		router.route(Method::Get, route, move |_, _| async move {
			let mut response = browser_resource(kind, bytes);
			if kind.starts_with("text/html") {
				response.headers.insert(
					"content-security-policy".into(),
					"frame-ancestors 'none'".into(),
				);
			}
			Ok(response)
		})?;
	}
	Ok(())
}

/// Retains admission and checks the current session and workspace relationship for each request.
fn mount_client_route(
	router: &mut Router,
	clients: &Arc<FeatureClients>,
	path: &str,
	workspace: bool,
	operation: ClientRoute,
) -> DemoResult {
	let clients = Arc::clone(clients);
	let operation = Arc::new(operation);
	router.route(Method::Get, path, move |request, host| {
		let clients = Arc::clone(&clients);
		let operation = Arc::clone(&operation);
		async move {
			let Ok(_permit) = clients.runtime.enter() else {
				return Ok(error(503, "Apps are changing. Try again shortly."));
			};
			let actor = match clients.services.viewer(&request).await {
				Ok(Some(actor)) => actor,
				Ok(None) => return Ok(error(401, "Please sign in.")),
				Err(_) => return Ok(error(503, "Apps are unavailable.")),
			};
			let scope = if workspace {
				let parameters = path_parameters(&host).unwrap_or_default();
				let Some(id) = parameters
					.get("organization")
					.filter(|id| ulid::Ulid::from_string(id).is_ok())
				else {
					return Ok(error(404, "Workspace not found."));
				};
				match workspace_owned(&clients.services.database, id, &actor.id).await {
					Ok(true) => Some(PluginScope::new("organization", id)),
					Ok(false) => return Ok(error(404, "Workspace not found.")),
					Err(_) => return Ok(error(503, "Apps are unavailable.")),
				}
			} else {
				None
			};
			let mut reply = clients
				.respond(&operation, &actor.id, scope.as_ref())
				.await
				.unwrap_or_else(|_| error(503, "Apps are unavailable."));
			reply
				.headers
				.insert("cache-control".into(), "private, no-store".into());
			Ok(reply)
		}
	})?;
	Ok(())
}

impl FeatureClients {
	/// Produces the selected surface after the host verifies the viewer and scope.
	async fn respond(
		&self,
		operation: &ClientRoute,
		actor: &str,
		scope: Option<&PluginScope>,
	) -> DemoResult<Response> {
		match operation {
			ClientRoute::Navigation => {
				let mut result = match scope {
					Some(scope) => self.plugins.navigation(actor, scope).await?,
					None => self.runtime.navigation(actor).await?,
				};
				result.apps.retain(|app| app.app_id != "demo");
				result.unavailable.retain(|app| app != "demo");
				Ok(response(200, json!(result)))
			}
			ClientRoute::Catalogue => {
				let scoped = match scope {
					Some(scope) => {
						let active: BTreeSet<_> = self
							.plugins
							.list(scope)
							.await?
							.into_iter()
							.filter(|state| state.active)
							.map(|state| state.app_id)
							.collect();
						let root = format!("{WORKSPACE_ASSETS}{}/", scope.id);
						self.runtime
							.active_apps()
							.scoped_browser_clients(&root)
							.into_iter()
							.filter(|client| active.contains(&client.id))
							.collect()
					}
					None => Vec::new(),
				};
				Ok(response(
					200,
					json!({ "apps": self.global.iter().chain(&scoped).collect::<Vec<_>>() }),
				))
			}
			ClientRoute::Asset {
				resource,
				scoped_app,
			} => {
				if let Some(app) = scoped_app {
					let Some(scope) = scope else {
						return Ok(error(404, "Workspace not found."));
					};
					if !self.plugins.is_active(app, scope).await? {
						return Ok(error(404, "App is unavailable in this workspace."));
					}
				}
				Ok(browser_resource(resource.content_type, resource.body))
			}
		}
	}
}

/// Returns an authored resource with an exact content type and same-origin policy.
fn browser_resource(content_type: &str, body: &[u8]) -> Response {
	Response {
		status: 200,
		headers: BTreeMap::from([
			("content-type".into(), content_type.into()),
			("x-content-type-options".into(), "nosniff".into()),
			("cross-origin-resource-policy".into(), "same-origin".into()),
		]),
		body: body.into(),
	}
}
