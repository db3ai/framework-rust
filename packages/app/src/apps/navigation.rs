//! Viewer-specific display contributions from admitted feature apps.

use std::collections::BTreeSet;
use std::error::Error;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::{FutureExt, future::join_all};
use serde::{Deserialize, Serialize};

use crate::db::Database;

use super::{AppDefinition, AppError, AppManagementError, PluginScope, RuntimeSession};

const MAX_NAVIGATION_COUNT: u64 = (1 << 53) - 1;

/// A nonnegative count and complete accessible label.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NavigationBadge {
	/// Count that can be represented exactly by the browser.
	pub count: u64,
	/// Complete plain-text label for the count.
	pub label: String,
}

/// One app-relative view with optional display annotations.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AppMenuItem {
	/// Stable identity unique among the app's links.
	pub id: String,
	/// Plain-text link label.
	pub label: String,
	/// App-relative path, empty for its root.
	pub path: String,
	/// Optional plain text below the link.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub description: Option<String>,
	/// Optional accessible count on this item.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub badge: Option<NavigationBadge>,
}

/// Display fields one admitted feature contributes for the current viewer.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct Navigation {
	/// Ordered links owned by the feature.
	pub items: Vec<AppMenuItem>,
	/// Optional short plain text beneath the app name.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub description: Option<String>,
	/// Optional accessible app count.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub badge: Option<NavigationBadge>,
}

impl Navigation {
	/// Checks the display contract independently of the HTTP adapter.
	pub(crate) fn validate(&self) -> Result<(), AppError> {
		if !valid_badge(self.badge.as_ref()) {
			return Err(AppError::new("invalid app navigation badge"));
		}
		let mut ids = BTreeSet::new();
		for item in &self.items {
			if item.id.trim().is_empty()
				|| item.label.trim().is_empty()
				|| !ids.insert(&item.id)
				|| !menu_path(&item.path)
				|| !valid_badge(item.badge.as_ref())
			{
				return Err(AppError::new(format!(
					"invalid or duplicate app navigation item {:?}",
					item.id
				)));
			}
		}
		Ok(())
	}
}

/// Accepts a root or lowercase app-relative path with no URL syntax.
fn menu_path(path: &str) -> bool {
	path.is_empty()
		|| path.split('/').all(|segment| {
			!segment.is_empty()
				&& segment
					.bytes()
					.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
		})
}

/// Restricts counts to the browser's safe integer range.
fn valid_badge(badge: Option<&NavigationBadge>) -> bool {
	badge.is_none_or(|badge| badge.count <= MAX_NAVIGATION_COUNT && !badge.label.trim().is_empty())
}

/// Registry-owned identity and viewer-specific display fields for one app.
#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppNavigation {
	/// Canonical app identity.
	pub app_id: String,
	/// Name declared by the app.
	pub name: String,
	/// Optional icon declared by the app.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub icon: Option<String>,
	/// Validated viewer-specific display fields.
	#[serde(flatten)]
	pub navigation: Navigation,
}

/// Browser-safe navigation for one viewer and a report of omitted failures.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct NavigationResult {
	/// Ordered contributions from the admitted apps.
	pub apps: Vec<AppNavigation>,
	/// IDs whose providers failed or returned invalid data.
	pub unavailable: Vec<String>,
}

/// Inputs supplied after the host authenticates the actor and authorizes the scope.
pub struct NavigationContext<'a> {
	/// The current authenticated actor.
	pub actor_id: &'a str,
	/// Optional host-owned scope for this request.
	pub scope: Option<&'a PluginScope>,
	/// Shared database used by the admitted runtime.
	pub database: &'a Database,
}

/// Selects the visible links for one viewer.
pub enum NavigationDecision {
	/// Use the static links from the compiled app.
	Declared,
	/// Hide the app for this viewer.
	Hidden,
	/// Replace the static links with the supplied contribution.
	Show(Navigation),
}

/// Asynchronous application-owned display work.
pub type NavigationFuture<'a> = Pin<
	Box<dyn Future<Output = Result<NavigationDecision, Box<dyn Error + Send + Sync>>> + Send + 'a>,
>;

/// Provides a fresh contribution under the caller's runtime admission.
pub type NavigationProvider =
	Arc<dyn for<'a> Fn(NavigationContext<'a>) -> NavigationFuture<'a> + Send + Sync>;

impl RuntimeSession {
	/// Collects display data from global apps admitted by the runtime.
	pub async fn navigation(
		self: &Arc<Self>,
		actor_id: &str,
	) -> Result<NavigationResult, AppManagementError> {
		if actor_id.trim().is_empty() {
			return Err(AppManagementError::Invalid(
				"app navigation requires an authenticated actor".into(),
			));
		}
		let _permit = self.enter()?;
		Ok(collect(self, actor_id, None, &BTreeSet::new()).await)
	}
}

/// Resolves admitted contributions concurrently while retaining dependency order.
pub(super) async fn collect(
	runtime: &RuntimeSession,
	actor_id: &str,
	scope: Option<&PluginScope>,
	active_plugins: &BTreeSet<String>,
) -> NavigationResult {
	let providers = runtime
		.active_apps()
		.definitions()
		.filter(|(path, app)| {
			app.manifest.plugin.is_none() || active_plugins.contains(path.as_str())
		})
		.map(|(path, app)| async move {
			let viewer = NavigationContext {
				actor_id,
				scope,
				database: runtime.database(),
			};
			let resolved = AssertUnwindSafe(resolve(app, viewer)).catch_unwind().await;
			(path, app, resolved)
		});
	let mut result = NavigationResult::default();
	for (path, app, resolved) in join_all(providers).await {
		match resolved {
			Ok(Ok(Some(navigation))) => result.apps.push(AppNavigation {
				app_id: path.to_string(),
				name: app.manifest.name.clone(),
				icon: app.manifest.icon.clone(),
				navigation,
			}),
			Ok(Ok(None)) => {}
			Ok(Err(error)) => {
				eprintln!("App navigation provider failed for {path}: {error}");
				result.unavailable.push(path.to_string());
			}
			Err(_) => {
				eprintln!("App navigation provider panicked for {path}");
				result.unavailable.push(path.to_string());
			}
		}
	}
	result
}

/// Resolves provider decisions and copies the browser links declared by older definitions.
async fn resolve(
	app: &AppDefinition,
	viewer: NavigationContext<'_>,
) -> Result<Option<Navigation>, Box<dyn Error + Send + Sync>> {
	let decision = match &app.navigation {
		Some(provider) => provider(viewer).await?,
		None => NavigationDecision::Declared,
	};
	match decision {
		NavigationDecision::Hidden => Ok(None),
		NavigationDecision::Show(value) => {
			value.validate()?;
			Ok(Some(value))
		}
		NavigationDecision::Declared => Ok(Some(Navigation {
			items: declared_navigation(app).unwrap_or_default(),
			..Navigation::default()
		})),
	}
}

/// Copies the manifest links or the older browser contribution without calling providers.
pub(super) fn declared_navigation(app: &AppDefinition) -> Option<Vec<AppMenuItem>> {
	app.manifest.navigation.clone().or_else(|| app.client.as_ref().map(|client| {
		client.navigation.iter().map(|item| AppMenuItem {
			id: item.id.clone(), label: item.label.clone(), path: item.path.clone(),
			description: None, badge: None,
		}).collect()
	}))
}
