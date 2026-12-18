//! Observable app namespace, dependency, ownership and dispatch contracts.

use crate::db::fields::UlidField;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::cli::{CommandDefinition, CommandOutput};
use crate::db::migrations::{MigrationScope, MigrationSet, ReleaseVersion};
use crate::db::{Field, Model};
use crate::http::{HttpError, Method, Request, Response, Router};
use crate::{App, AppOptions};

use super::{
	ActionDefinition, AppDefinition, AppManifest, AppPath, Apps, ClientEntry, JobDefinition,
	ModelDefinition, NavigationItem, ScheduleDefinition,
};

/// Creates an inert feature definition used by composition cases.
fn definition(id: &str) -> AppDefinition {
	AppDefinition::new(AppManifest::new(id, id, "1.0.0").unwrap())
}

/// Creates a framework request without depending on an HTTP adapter.
fn request(path: &str) -> Request {
	Request { remote_address: None,
		method: Method::Get,
		path: path.into(),
		query: None,
		headers: Default::default(),
		body: Vec::new(),
	}
}

/// Creates a valid runtime model without opening a database connection.
fn model(table: &str) -> Arc<Model> {
	Model::new(table, "id", vec![Field::new("id", UlidField::default())]).unwrap()
}

/// Rejects aliases and reserved paths while deriving collision-free SQL scopes.
#[test]
fn canonical_namespaces_are_unambiguous() {
	for value in [
		"",
		"/crm",
		"crm/",
		"crm//reports",
		"CRM",
		"db",
		"db3_internal",
		"crm__reports",
		"crm_",
		"crm/../reports",
		"crm%2freports",
	] {
		assert!(AppPath::new(value).is_err(), "accepted {value}");
	}
	let path = AppPath::new("crm/reports").unwrap();
	assert_eq!(path.route_prefix(), "/crm/reports");
	assert_eq!(path.command_prefix(), "crm:reports");
	assert_eq!(path.resource_prefix(), "crm.reports");
	assert_eq!(path.table_prefix(), "crm__reports_");
	assert_eq!(path.parent().unwrap().as_str(), "crm");
	assert_ne!(
		AppPath::new("crm_reports").unwrap().table_prefix(),
		path.table_prefix()
	);
}

/// Keeps ordinary application actions visible even when they use a resumable protocol verb.
#[test]
fn buffered_actions_cannot_be_classified_as_upload_continuations() {
	let action = ActionDefinition::new(Method::Patch, "contact", "edit", |_request, _host| async {
		Ok(Response::text(200, "ok"))
	}).unwrap();
	assert!(action.upload_continuation().is_err());
}

/// Combines the same definition shape at every level and executes selected commands.
#[tokio::test]
async fn nested_apps_share_the_host_and_scope_every_contribution() {
	let invocations = Arc::new(AtomicUsize::new(0));
	let observed = Arc::clone(&invocations);
	let mut reports = definition("reports");
	reports.commands.push(
		CommandDefinition::new("export", "Export reports", move |context| {
			let observed = Arc::clone(&observed);
			async move {
				observed.fetch_add(1, Ordering::SeqCst);
				Ok(CommandOutput::success(serde_json::json!({
					"project": context.app.config().get("project"),
					"format": context.arguments["format"]
				})))
			}
		})
		.unwrap()
		.argument("format", true)
		.unwrap(),
	);
	reports
		.models
		.push(ModelDefinition::new("Report", model("crm__reports_rows")));
	reports.jobs.push(JobDefinition::new("refresh", 2));
	reports
		.schedules
		.push(ScheduleDefinition::new("nightly", "refresh", 2, 86_400));
	let mut client = ClientEntry::new("client/index.js").unwrap();
	client
		.navigation
		.push(NavigationItem::new("reports", "Reports", "report/list"));
	reports.client = Some(client);
	let mut crm = definition("crm");
	crm.children.push(reports);
	let apps = Apps::new(vec![crm, definition("inventory")]).unwrap();
	assert_eq!(invocations.load(Ordering::SeqCst), 0);
	assert_eq!(apps.describe().len(), 3);
	let active = apps.activate(&["crm/reports", "crm"]).unwrap();
	assert_eq!(
		active
			.describe()
			.iter()
			.map(|entry| entry.path.as_str())
			.collect::<Vec<_>>(),
		vec!["crm", "crm/reports"]
	);
	assert_eq!(active.models()[0].name, "crm.reports.Report");
	assert_eq!(active.jobs()[0].name, "crm.reports.refresh");
	assert_eq!(active.schedules()[0].job, "crm.reports.refresh");
	let commands = active.commands().unwrap();
	assert_eq!(commands.describe()[0].name, "crm:reports:export");
	assert_eq!(invocations.load(Ordering::SeqCst), 0);
	let host = Arc::new(
		App::new(AppOptions {
			config: [("project".into(), "shared host".into())].into(),
			..Default::default()
		})
		.unwrap(),
	);
	let result = commands
		.execute("crm:reports:export", &["csv".into()], Arc::clone(&host))
		.await
		.unwrap();
	assert_eq!(
		result.value,
		serde_json::json!({"project": "shared host", "format": "csv"})
	);
	assert_eq!(invocations.load(Ordering::SeqCst), 1);
	assert!(apps
		.activate(&["crm"])
		.unwrap()
		.commands()
		.unwrap()
		.describe()
		.is_empty());
	assert!(apps.activate(&["crm/reports"]).is_err());
	host.close().await.unwrap();
}

/// Guards controller dispatch before app handlers and preserves empty selection behavior.
#[tokio::test]
async fn actions_require_an_explicit_host_guard() {
	let invocations = Arc::new(AtomicUsize::new(0));
	let observed = Arc::clone(&invocations);
	let mut crm = definition("crm");
	crm.actions.push(
		ActionDefinition::new(Method::Get, "contact", "list", move |_request, host| {
			let observed = Arc::clone(&observed);
			async move {
				observed.fetch_add(1, Ordering::SeqCst);
				assert_eq!(host.config().get("project"), Some("shared"));
				Ok(Response::text(200, "contacts"))
			}
		})
		.unwrap(),
	);
	let apps = Apps::new(vec![crm]).unwrap();
	let active = apps.activate(&["crm"]).unwrap();
	let mut router = Router::new();
	active
		.mount_routes(&mut router, |owner, request, _host| async move {
			assert_eq!(owner.as_str(), "crm");
			if request.headers.get("authorization").map(String::as_str) != Some("verified fixture")
			{
				return Err(HttpError::client(401, "Authentication required").unwrap());
			}
			Ok(request)
		})
		.unwrap();
	let host = Arc::new(
		App::new(AppOptions {
			config: [("project".into(), "shared".into())].into(),
			..Default::default()
		})
		.unwrap(),
	);
	assert_eq!(
		router
			.dispatch(request("/crm/contact/list"), Arc::clone(&host))
			.await
			.status,
		401
	);
	assert_eq!(invocations.load(Ordering::SeqCst), 0);
	let mut accepted = request("/crm/contact/list");
	accepted
		.headers
		.insert("authorization".into(), "verified fixture".into());
	assert_eq!(
		router.dispatch(accepted, Arc::clone(&host)).await.body,
		b"contacts"
	);
	assert_eq!(invocations.load(Ordering::SeqCst), 1);
	let mut empty = Router::new();
	apps.activate(&[])
		.unwrap()
		.mount_routes(&mut empty, |_owner, request, _host| async { Ok(request) })
		.unwrap();
	assert_eq!(
		empty
			.dispatch(request("/crm/contact/list"), Arc::clone(&host))
			.await
			.status,
		404
	);
	host.close().await.unwrap();
}

/// A conflict with an existing host route cannot leave earlier app routes mounted.
#[tokio::test]
async fn route_mount_failure_is_atomic() {
	let mut crm = definition("crm");
	for action in ["first", "conflict"] {
		crm.actions.push(
			ActionDefinition::new(Method::Get, "contact", action, |_request, _host| async {
				Ok(Response::text(200, "app"))
			})
			.unwrap(),
		);
	}
	let active = Apps::new(vec![crm]).unwrap().activate(&["crm"]).unwrap();
	let mut router = Router::new();
	router
		.route(
			Method::Get,
			"/crm/contact/conflict",
			|_request, _host| async { Ok(Response::text(200, "host")) },
		)
		.unwrap();
	assert!(active
		.mount_routes(&mut router, |_owner, request, _host| async { Ok(request) })
		.is_err());
	let host = Arc::new(App::new(AppOptions::default()).unwrap());
	assert_eq!(
		router
			.dispatch(request("/crm/contact/first"), Arc::clone(&host))
			.await
			.status,
		404
	);
	assert_eq!(
		router
			.dispatch(request("/crm/contact/conflict"), Arc::clone(&host))
			.await
			.body,
		b"host"
	);
	host.close().await.unwrap();
}

/// Requires dependency closure and rejects unavailable, incompatible and cyclic graphs.
#[test]
fn dependencies_are_validated_before_selection() {
	let mut crm = definition("crm");
	crm.manifest.requires.insert("inventory".into(), 1);
	assert!(Apps::new(vec![crm.clone()]).is_err());
	let mut inventory = definition("inventory");
	inventory.manifest.api_version = 2;
	assert!(Apps::new(vec![crm.clone(), inventory.clone()]).is_err());
	inventory.manifest.api_version = 1;
	let apps = Apps::new(vec![crm.clone(), inventory.clone()]).unwrap();
	assert!(apps.activate(&["crm"]).is_err());
	assert!(apps.activate(&["crm", "crm", "inventory"]).is_err());
	assert!(apps.activate(&["missing"]).is_err());
	assert_eq!(
		apps.activate(&["crm", "inventory"]).unwrap().describe()[0]
			.path
			.as_str(),
		"inventory"
	);
	inventory.manifest.requires.insert("crm".into(), 1);
	assert!(Apps::new(vec![crm, inventory]).is_err());
	let mut parent = definition("crm");
	parent.manifest.requires.insert("crm/reports".into(), 1);
	parent.children.push(definition("reports"));
	assert!(Apps::new(vec![parent]).is_err());
}

/// Optional apps may be absent or disabled, but incompatible present code is refused.
#[test]
fn optional_dependencies_do_not_force_activation() {
	let mut crm = definition("crm");
	crm.manifest.optional.insert("inventory".into(), 1);
	assert!(Apps::new(vec![crm.clone()])
		.unwrap()
		.activate(&["crm"])
		.is_ok());
	let inventory = definition("inventory");
	let apps = Apps::new(vec![crm.clone(), inventory.clone()]).unwrap();
	assert_eq!(apps.activate(&["crm"]).unwrap().describe().len(), 1);
	assert_eq!(
		apps.activate(&["crm", "inventory"]).unwrap().describe()[0]
			.path
			.as_str(),
		"inventory"
	);
	let mut incompatible = inventory;
	incompatible.manifest.api_version = 2;
	assert!(Apps::new(vec![crm, incompatible]).is_err());
}

/// Validates every app, including inactive code, before any registry is returned.
#[test]
fn duplicate_and_cross_owned_contributions_fail_catalogue_construction() {
	assert!(Apps::new(vec![definition("crm"), definition("crm")]).is_err());
	let mut crm = definition("crm");
	crm.models
		.push(ModelDefinition::new("Contact", model("inventory_contacts")));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.models
		.push(ModelDefinition::new("Report", model("crm__reports_rows")));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.models
		.push(ModelDefinition::new("Contact", model("crm_contacts")));
	crm.models
		.push(ModelDefinition::new("Other", model("crm_contacts")));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.jobs.push(JobDefinition::new("refresh", 1));
	crm.jobs.push(JobDefinition::new("refresh", 2));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.jobs.push(JobDefinition::new("refresh", 1));
	crm.schedules
		.push(ScheduleDefinition::new("hourly", "refresh", 2, 3_600));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.schedules
		.push(ScheduleDefinition::new("hourly", "missing", 1, 3_600));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	let action = ActionDefinition::new(Method::Get, "contact", "list", |_request, _host| async {
		Ok(Response::text(200, "ok"))
	})
	.unwrap();
	crm.actions.extend([action.clone(), action]);
	assert!(Apps::new(vec![crm]).is_err());
}

/// Refuses case-sensitive aliases that collide on common MariaDB installations.
#[test]
fn app_table_names_are_portable_across_database_case_policies() {
	let mut crm = definition("crm");
	crm.models
		.push(ModelDefinition::new("Contact", model("crm_Contacts")));
	assert!(Apps::new(vec![crm]).is_err());
	let mut crm = definition("crm");
	crm.models
		.push(ModelDefinition::new("Contact", model("crm_contacts")));
	assert!(Apps::new(vec![crm]).is_ok());
}

/// Public client metadata excludes paths that could escape its package or app.
#[test]
fn client_paths_and_release_metadata_are_validated() {
	for entry in [
		"../server/main.rs",
		"/client/index.js",
		"https://example.com/app.js",
		"client\\index.js",
		"client/%2e%2e/server.js",
	] {
		assert!(ClientEntry::new(entry).is_err());
	}
	let mut crm = definition("crm");
	let mut client = ClientEntry::new("client/index.js").unwrap();
	client
		.navigation
		.push(NavigationItem::new("contacts", "Contacts", "../inventory"));
	crm.client = Some(client);
	assert!(Apps::new(vec![crm]).is_err());
	for version in ["01.0.0", "1", "1.2.3-beta", "1.0.-1"] {
		assert!(AppManifest::new("crm", "CRM", version).is_err());
	}
}

/// Installation assets must belong to the same app path and release as their definition.
#[test]
fn migration_assets_keep_explicit_app_ownership() {
	let mut crm = definition("crm");
	crm.migrations = Some(
		MigrationSet::new(
			MigrationScope::new("crm").unwrap(),
			ReleaseVersion::new(1, 0, 0),
			Vec::new(),
		)
		.unwrap(),
	);
	let active = Apps::new(vec![crm.clone()])
		.unwrap()
		.activate(&["crm"])
		.unwrap();
	assert_eq!(active.migrations()[0].migrations.scope().owner(), "crm");
	crm.migrations = Some(
		MigrationSet::new(
			MigrationScope::new("inventory").unwrap(),
			ReleaseVersion::new(1, 0, 0),
			Vec::new(),
		)
		.unwrap(),
	);
	assert!(Apps::new(vec![crm.clone()]).is_err());
	crm.migrations = Some(
		MigrationSet::new(
			MigrationScope::new("crm").unwrap(),
			ReleaseVersion::new(2, 0, 0),
			Vec::new(),
		)
		.unwrap(),
	);
	assert!(Apps::new(vec![crm]).is_err());
}
