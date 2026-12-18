//! Authenticated Notes workspaces and their optional scoped memo feature.

use std::collections::BTreeMap;
use std::sync::Arc;

use db3_app::apps::{
	AppDefinition, AppManifest, AppMenuItem, Apps, BrowserClientBundle, BrowserClientDeclaration,
	NavigationItem, PluginError, PluginOptions, PluginScope, PluginSpec, Plugins, RouteFailure,
	RouteResult, RuntimeSession,
};
use db3_app::auth::Identity;
use db3_app::db::Database;
use db3_app::http::{Method, Request, Response, Router, path_parameters};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{
	DemoResult, DemoServices,
	designed_tables::DesignedTables,
	provider_routes::{error, response},
};

pub(super) const PLUGIN: &str = "workspace_notes";
const WORKSPACES: &str = "/api/note-workspaces";
const SWITCH: &str = "/api/note-workspaces/:organization/plugin";
const MEMO: &str = "/api/note-workspaces/:organization/memo";
const INTEGRATION: &str = "/api/note-workspaces/:organization/integration";
const SEND_MEMO: &str = "/api/note-workspaces/:organization/integration/send-memo";

#[derive(Clone, Copy)]
enum Operation {
	Create,
	List,
	Switch,
	Memo,
	Integration(super::workspace_integration::Action),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceName {
	name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceSwitch {
	active: bool,
}

/// Declares the optional feature alongside the same Notes definition in every role.
pub(super) fn catalogue(notes: AppDefinition, designs: &DesignedTables) -> DemoResult<Apps> {
	let mut definitions = vec![notes];
	definitions.extend(local_features()?);
	definitions.extend(designs.definition().cloned());
	definitions.extend(super::packaged_apps::packaged_apps()?);
	Ok(Apps::new(definitions)?)
}

/// Supplies the same local feature declarations to both release and offline authoring commands.
pub(super) fn local_features() -> DemoResult<Vec<AppDefinition>> {
	let mut feature = AppDefinition::new(AppManifest::new(PLUGIN, "Workspace Notes", "1.0.0")?);
	feature.manifest.description = Some("A private memo per workspace.".into());
	feature.manifest.navigation = Some(vec![AppMenuItem {
		id: "memo".into(),
		label: "Memo".into(),
		path: String::new(),
		description: None,
		badge: None,
	}]);
	feature.manifest.plugin = Some(PluginSpec {
		scope: "organization".into(),
		default_on: false,
	});
	super::workspace_api::add_memo_actions(&mut feature)?;
	feature.actions.push(super::workspace_upload::action()?);
	feature.actions.push(super::workspace_download::action()?);
	feature.actions.extend(super::workspace_upload::continuations()?);
	feature.actions.extend(super::workspace_disk_upload::actions()?);
	feature = feature.with_browser_client(BrowserClientBundle::new(
		BrowserClientDeclaration {
			entry: "memo.mjs".into(),
			styles: vec![],
			files: vec![],
			navigation: vec![NavigationItem::new("memo", "Memo", "")],
		},
		BTreeMap::from([(
			"memo.mjs".into(),
			include_bytes!("../assets/notes/workspace-memo.mjs").as_slice(),
		)]),
	)?);
	Ok(vec![feature, super::review_labels::definition()?])
}

/// Prepares the standalone host's owned workspace directory during explicit migration.
pub(super) async fn migrate(database: &Database) -> DemoResult {
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS notes_workspaces (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
		owner CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		name VARCHAR(80) NOT NULL,
		memo TEXT NOT NULL
	) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
	)
	.execute(database.executor())
	.await?;
	sqlx::query("ALTER TABLE notes_workspaces ADD COLUMN IF NOT EXISTS integration_settings LONGTEXT NULL")
		.execute(database.executor())
		.await?;
	Ok(())
}

/// Mounts the shared API on the real Notes session store and admitted runtime.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	runtime: Arc<RuntimeSession>,
	origin: &str,
) -> DemoResult {
	let plugins = Arc::new(Plugins::new(Arc::clone(&runtime), PluginOptions::default()));
	let mounted = [
		(Method::Post, WORKSPACES, Operation::Create),
		(Method::Get, WORKSPACES, Operation::List),
		(Method::Get, SWITCH, Operation::Switch),
		(Method::Put, SWITCH, Operation::Switch),
		(Method::Get, MEMO, Operation::Memo),
		(Method::Put, MEMO, Operation::Memo),
		(Method::Get, INTEGRATION, Operation::Integration(super::workspace_integration::Action::Status)),
		(Method::Put, INTEGRATION, Operation::Integration(super::workspace_integration::Action::Save)),
		(Method::Post, SEND_MEMO, Operation::Integration(super::workspace_integration::Action::SendMemo)),
	];
	for (method, path, operation) in mounted {
		let plugins = Arc::clone(&plugins);
		let runtime = Arc::clone(&runtime);
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		router.route(method, path, move |request, host| {
			let plugins = Arc::clone(&plugins);
			let runtime = Arc::clone(&runtime);
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let Ok(_permit) = runtime.enter() else {
					return Ok(error(503, "Application is unavailable."));
				};
				let actor = match services.viewer(&request).await {
					Ok(Some(actor)) => actor,
					Ok(None) => return Ok(error(401, "Please sign in.")),
					Err(_) => return Ok(error(500, "The request could not be completed.")),
				};
				let parameters = path_parameters(&host).unwrap_or_default();
				let result = handle(
					&services,
					&plugins,
					operation,
					parameters.get("organization").map(String::as_str),
					&actor,
					&request,
				)
				.await;
				Ok(result.unwrap_or_else(workspace_error))
			}
		})?;
	}
	super::workspace_api::mount(
		router,
		Arc::clone(&services),
		Arc::clone(&runtime),
		plugins,
		origin,
	)?;
	super::workspace_files::mount(router, services, runtime, origin)
}

/// Tests the current host-owned workspace relationship for the authenticated actor.
pub(super) async fn workspace_owned(
	database: &Database,
	id: &str,
	actor: &str,
) -> Result<bool, sqlx::Error> {
	sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM notes_workspaces WHERE id=? AND owner=?)")
		.bind(id)
		.bind(actor)
		.fetch_one(database.executor())
		.await
}

/// Checks host ownership before reading any activation or executing private memo work.
async fn handle(
	services: &DemoServices,
	plugins: &Plugins,
	operation: Operation,
	id: Option<&str>,
	actor: &Identity,
	request: &Request,
) -> DemoResult<Response> {
	let database = &services.database;
	if let Operation::Integration(action) = operation {
		let id = require_workspace(database, id, &actor.id).await?;
		require_memo_plugin(plugins, Some(id)).await?;
		let Some(integration) = &services.workspace_integration else {
			return Ok(error(503, "Workspace memo email is unavailable."));
		};
		return integration.handle(database, action, id, actor, request).await;
	}
	let actor = actor.id.as_str();
	if matches!(operation, Operation::List) {
		let rows = sqlx::query_as::<_, (String, String)>(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4),name
			FROM notes_workspaces WHERE owner=? ORDER BY name,id",
		)
		.bind(actor)
		.fetch_all(database.executor())
		.await?;
		let workspaces = rows
			.into_iter()
			.map(|(id, name)| json!({"id":id,"name":name}))
			.collect::<Vec<_>>();
		return Ok(response(200, json!({"workspaces":workspaces})));
	}
	if matches!(operation, Operation::Create) {
		let Ok(body) = serde_json::from_slice::<WorkspaceName>(&request.body) else {
			return Ok(error(400, "Enter a workspace name."));
		};
		let name = body.name.trim();
		if name.is_empty() || name.len() > 80 {
			return Ok(error(400, "Enter a workspace name."));
		}
		let id = ulid::Ulid::new().to_string();
		sqlx::query("INSERT INTO notes_workspaces (id,owner,name,memo) VALUES (?,?,?,'')")
			.bind(&id)
			.bind(actor)
			.bind(name)
			.execute(database.executor())
			.await?;
		return Ok(response(201, json!({"workspace":{"id":id,"name":name}})));
	}
	if matches!(operation, Operation::Switch) {
		let id = require_workspace(database, id, actor).await?;
		let scope = PluginScope::new("organization", id);
		let state = if request.method == Method::Get {
			plugins
				.list(&scope)
				.await?
				.into_iter()
				.find(|state| state.app_id == PLUGIN)
				.ok_or(PluginError::Unavailable)?
		} else {
			let Ok(input) = serde_json::from_slice::<WorkspaceSwitch>(&request.body) else {
				return Ok(error(400, "Choose whether the plugin is active."));
			};
			plugins
				.set_active(PLUGIN, scope, actor, input.active)
				.await?
		};
		return Ok(response(200, json!(state)));
	}
	let input = serde_json::from_slice::<Value>(&request.body).unwrap_or(Value::Null);
	let memo = workspace_memo(database, plugins, id, actor, request.method, input).await?;
	Ok(response(200, memo))
}

/// Resolves a workspace only for its current owner.
pub(super) async fn require_workspace<'a>(
	database: &Database,
	id: Option<&'a str>,
	actor: &str,
) -> RouteResult<&'a str> {
	let missing = || RouteFailure::new(404, "Workspace not found.");
	let id = id
		.filter(|id| ulid::Ulid::from_string(id).is_ok())
		.ok_or_else(missing)?;
	if !workspace_owned(database, id, actor).await? {
		return Err(missing().into());
	}
	Ok(id)
}

/// Preserves the workspace panel's owner-first admission and private response.
async fn workspace_memo(
	database: &Database,
	plugins: &Plugins,
	id: Option<&str>,
	actor: &str,
	method: Method,
	input: Value,
) -> RouteResult<Value> {
	let id = require_workspace(database, id, actor).await?;
	require_memo_plugin(plugins, Some(id)).await?;
	let text = workspace_memo_value(database, id, actor, method, input).await?;
	Ok(json!({ "text": text }))
}

/// Checks the current workspace feature activation for the raw route binding.
pub(super) async fn require_memo_plugin(plugins: &Plugins, id: Option<&str>) -> RouteResult<()> {
	let id = id
		.filter(|id| ulid::Ulid::from_string(id).is_ok())
		.ok_or(PluginError::Unavailable)?;
	let scope = PluginScope::new("organization", id);
	let active = match plugins.is_active(PLUGIN, &scope).await {
		Ok(active) => active,
		Err(PluginError::Unavailable) => false,
		Err(error) => return Err(error.into()),
	};
	if !active {
		return Err(PluginError::Unavailable.into());
	}
	Ok(())
}

/// Reads or replaces the owner's memo once the app has admitted the operation.
pub(super) async fn workspace_memo_value(
	database: &Database,
	id: &str,
	actor: &str,
	method: Method,
	input: Value,
) -> RouteResult<String> {
	let text: String = if method == Method::Get {
		sqlx::query_scalar("SELECT memo FROM notes_workspaces WHERE id=? AND owner=?")
			.bind(id)
			.bind(actor)
			.fetch_one(database.executor())
			.await?
	} else {
		let text = input
			.as_object()
			.filter(|fields| fields.len() == 1)
			.and_then(|fields| fields.get("text"))
			.and_then(Value::as_str)
			.filter(|text| text.len() <= 4096)
			.ok_or_else(|| RouteFailure::new(400, "Enter a memo up to 4096 bytes."))?;
		sqlx::query("UPDATE notes_workspaces SET memo=? WHERE id=? AND owner=?")
			.bind(normalize_workspace_memo(text))
			.bind(id)
			.bind(actor)
			.execute(database.executor())
			.await?;
		text.to_owned()
	};
	Ok(text)
}

/// Applies the same boundary whitespace rule as the TypeScript memo field.
fn normalize_workspace_memo(text: &str) -> &str {
	text.trim_matches(|character: char| {
		character == '\u{feff}' || character.is_whitespace() && character != '\u{85}'
	})
}

/// Maps scoped refusals to public errors while keeping database diagnostics private.
pub(super) fn workspace_error(failure: Box<dyn std::error::Error + Send + Sync>) -> Response {
	if let Some(refusal) = failure.downcast_ref::<RouteFailure>() {
		return error(refusal.status, &refusal.message);
	}
	match failure.downcast_ref::<PluginError>() {
		Some(PluginError::Unavailable) => error(404, "Workspace Notes is unavailable."),
		Some(PluginError::InvalidScope) => error(400, "Invalid workspace scope."),
		Some(PluginError::Dependency(_)) => {
			error(409, "A workspace feature dependency prevents the switch.")
		}
		_ => error(500, "The request could not be completed."),
	}
}
