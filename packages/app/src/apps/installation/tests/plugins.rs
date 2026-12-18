//! Real scoped activation tests against the shared plugin ancestry fixture.

#[path = "../../../testing/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use db3_app::apps::{
	ActionDefinition, AppDefinition, AppManager, AppManifest, Apps, PluginError, PluginHooks,
	PluginOptions, PluginScope, PluginSpec, PluginState, Plugins,
};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::http::{HttpError, Method, Request, Response, Router};
use db3_app::{App, AppOptions};
use serde::Deserialize;
use support::{with_database, TestResult};

const BASE: &str = "scanner";
const CHILD: &str = "security_ai";

#[derive(Deserialize)]
struct Scope {
	#[serde(rename = "type")]
	kind: String,
	id: String,
}

impl Scope {
	/// Copies the observed cross-language wire identity into the runtime scope type.
	fn plugin(&self) -> PluginScope {
		PluginScope::new(&self.kind, &self.id)
	}
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	organization: Scope,
	other_organization: Scope,
	app: Scope,
	sibling: Scope,
	parents: BTreeMap<String, String>,
	actor_id: String,
}

/// Loads the shared exact scope IDs and host-specific ancestry.
fn fixture() -> Result<Fixture, Box<dyn std::error::Error + Send + Sync>> {
	let root = std::env::var_os("DB3_CONTRACTS_DIR")
		.map(PathBuf::from)
		.unwrap_or_else(|| {
			PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts")
		});
	let fixture: Fixture =
		serde_json::from_slice(&std::fs::read(root.join("fixtures/app-plugins-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	Ok(fixture)
}

/// Checks a shared parent/child activation across processes, including rollback of a failed effect.
#[tokio::test]
async fn scoped_activation_and_effects_survive_process_replacement() -> TestResult {
	with_database("plugin_scope", |database| async move {
		let fixture = fixture()?;
		let mut base = AppDefinition::new(AppManifest::new(BASE, "Notes Access", "1.0.0")?);
		base.manifest.plugin = Some(PluginSpec {
			scope: fixture.organization.kind.clone(),
			default_on: true,
		});
		let mut child = AppDefinition::new(AppManifest::new(CHILD, "Notes Review", "1.0.0")?);
		child.manifest.plugin = Some(PluginSpec {
			scope: fixture.app.kind.clone(),
			default_on: false,
		});
		child.manifest.requires.insert(BASE.into(), 1);
		child.actions.push(
			ActionDefinition::new(Method::Get, "review", "show", |_, _| async {
				Ok(Response::json(200, br#"{"allowed":true}"#.as_slice()))
			})?
			.at("/apps/:app/review")?,
		);
		let effects = Arc::new(AtomicUsize::new(0));
		child.plugin_hooks = PluginHooks::default().activated({
			let effects = Arc::clone(&effects);
			move |connection, change| {
				effects.fetch_add(1, Ordering::SeqCst);
				Box::pin(async move {
					sqlx::query("INSERT INTO plugin_effects(scope_id) VALUES (?)")
						.bind(&change.state.scope.id)
						.execute(connection)
						.await?;
					Ok(())
				})
			}
		});
		let manager = AppManager::new(
			database.clone(),
			Apps::new(vec![child.clone(), base.clone()])?,
		);
		manager.initialize().await?;
		manager.install(BASE, MigrationPolicy::default()).await?;
		manager.install(CHILD, MigrationPolicy::default()).await?;
		sqlx::query(
			"CREATE TABLE plugin_effects (scope_id VARBINARY(120) PRIMARY KEY) ENGINE=InnoDB",
		)
		.execute(database.pool())
		.await?;
		let first = manager.start_runtime().await?;
		let second = manager.start_runtime().await?;
		let one = Plugins::new(Arc::clone(&first), options(&fixture)?);
		let two = Plugins::new(Arc::clone(&second), options(&fixture)?);
		let org = fixture.organization.plugin();
		let app = fixture.app.plugin();
		let sibling = fixture.sibling.plugin();
		let host = Arc::new(App::new(AppOptions::default())?);
		let mut routes = Router::new();
		first.mount_routes_with_plugins(
			&mut routes,
			options(&fixture)?,
			|_, request, _| async move {
				if request.headers.contains_key("actor") {
					Ok(request)
				} else {
					Err(HttpError {
						status: 401,
						message: "Please sign in.".into(),
					})
				}
			},
		)?;
		assert_eq!(
			routes
				.dispatch(review_request(&app.id, false), Arc::clone(&host))
				.await
				.status,
			401
		);
		assert_eq!(
			routes
				.dispatch(review_request(&app.id, true), Arc::clone(&host))
				.await
				.status,
			404
		);
		assert!(one.is_active(BASE, &app).await?);
		assert!(!one.is_active(CHILD, &app).await?);
		assert!(matches!(
			one.set_active(CHILD, org.clone(), &fixture.actor_id, true)
				.await,
			Err(PluginError::InvalidScope)
		));
		assert!(matches!(
			one.set_active(CHILD, app.clone(), "other", true).await,
			Err(PluginError::Operation(_))
		));
		let (left, right) = tokio::join!(
			one.set_active(CHILD, app.clone(), &fixture.actor_id, true),
			two.set_active(CHILD, app.clone(), &fixture.actor_id, true),
		);
		assert_eq!(left?, right?);
		assert_eq!(effects.load(Ordering::SeqCst), 1);
		assert_eq!(
			routes
				.dispatch(review_request(&app.id, true), Arc::clone(&host))
				.await
				.status,
			200
		);
		assert_eq!(
			routes
				.dispatch(review_request(&sibling.id, true), Arc::clone(&host))
				.await
				.status,
			404
		);
		assert_eq!(
			two.list(&app).await?,
			[
				PluginState {
					app_id: BASE.into(),
					scope: org.clone(),
					active: true
				},
				PluginState {
					app_id: CHILD.into(),
					scope: app.clone(),
					active: true
				},
			]
		);
		assert!(matches!(
			two.set_active(BASE, org.clone(), &fixture.actor_id, false)
				.await,
			Err(PluginError::Dependency(_))
		));
		assert!(matches!(
			one.set_active(CHILD, sibling.clone(), &fixture.actor_id, true)
				.await,
			Err(PluginError::Operation(_))
		));
		assert!(!two.is_active(CHILD, &sibling).await?);
		let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM plugin_effects")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(rows, 1);
		one.set_active(CHILD, app.clone(), &fixture.actor_id, false)
			.await?;
		two.set_active(BASE, org.clone(), &fixture.actor_id, false)
			.await?;
		assert!(
			two.is_active(BASE, &fixture.other_organization.plugin())
				.await?
		);
		assert!(matches!(
			two.set_active(CHILD, app, &fixture.actor_id, true).await,
			Err(PluginError::Dependency(_))
		));
		first.close().await?;
		second.close().await?;
		host.close().await?;
		let replaced = manager.start_runtime().await?;
		let store = Plugins::new(Arc::clone(&replaced), options(&fixture)?);
		assert!(!store.is_active(BASE, &org).await?);
		replaced.close().await?;

		base.manifest.plugin = None;
		let changed = AppManager::new(database, Apps::new(vec![base, child])?);
		assert!(
			changed.start_runtime().await.is_err(),
			"a changed same-release scope bypassed admission"
		);
		Ok(())
	})
	.await
}

/// Supplies a trusted test actor header to exercise the router's authorization order.
fn review_request(id: &str, authorized: bool) -> Request {
	Request {
		method: Method::Get,
		path: format!("/{CHILD}/apps/{id}/review"),
		query: None,
		remote_address: None,
		headers: if authorized {
			BTreeMap::from([("actor".into(), "person".into())])
		} else {
			BTreeMap::new()
		},
		body: Vec::new(),
	}
}

/// Configures the fixture host's ancestry, permission check and intentionally fallible change effect.
fn options(fixture: &Fixture) -> Result<PluginOptions, PluginError> {
	let parents = Arc::new(fixture.parents.clone());
	let actor = Arc::new(fixture.actor_id.clone());
	let sibling = Arc::new(fixture.sibling.id.clone());
	Ok(PluginOptions::default()
		.parent(&fixture.app.kind, move |_, id| {
			let parent = parents
				.get(id)
				.map(|id| PluginScope::new("organization", id));
			Box::pin(async move { Ok(parent) })
		})?
		.check(move |_, change| {
			let allowed = change.actor_id == *actor;
			Box::pin(async move {
				if !allowed {
					return Err(std::io::Error::other("the host refused the change").into());
				}
				Ok(())
			})
		})
		.changed(move |_, change| {
			let reject = change.state.app_id == CHILD
				&& change.state.scope.id == *sibling
				&& change.state.active;
			Box::pin(async move {
				if reject {
					return Err(std::io::Error::other("the change effect failed").into());
				}
				Ok(())
			})
		}))
}
