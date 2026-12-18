//! Scope resolution and effective availability inside one application transaction.

use std::collections::HashSet;

use sqlx::MySqlConnection;

use super::{required, AppManifest, AppPath, PluginError, PluginScope, PluginSpec, Plugins};

/// A complete read or change's scoped view over the admitted catalogue.
pub(super) struct PluginView<'a> {
	service: &'a Plugins,
	connection: &'a mut MySqlConnection,
}

impl<'a> PluginView<'a> {
	/// Binds a host scope resolver to the current availability snapshot.
	pub(super) fn new(service: &'a Plugins, connection: &'a mut MySqlConnection) -> Self {
		Self {
			service,
			connection,
		}
	}

	/// Resolves a scope through at most eight host-owned levels.
	pub(super) async fn at(
		&mut self,
		scope: &PluginScope,
		kind: &str,
	) -> Result<Option<PluginScope>, PluginError> {
		let mut current = scope.clone();
		for _ in 0..8 {
			if current.kind == kind {
				return Ok(Some(current));
			}
			let Some(resolve) = self.service.options.parents.get(&current.kind) else {
				break;
			};
			let Some(parent) = resolve(self.connection, &current.id).await? else {
				break;
			};
			if !parent.valid() {
				return Err(PluginError::InvalidScope);
			}
			current = parent;
		}
		Ok(None)
	}

	/// Reads exactly one scope's switch and falls back to the declared default only for an absent row.
	pub(super) async fn own(
		&mut self,
		id: &AppPath,
		spec: &PluginSpec,
		scope: &PluginScope,
	) -> Result<bool, PluginError> {
		let active: Option<bool> = sqlx::query_scalar(
			"SELECT active FROM db3_app_plugin_activations WHERE app_id=? AND scope_type=? AND scope_id=?",
		).bind(id.as_str()).bind(&scope.kind).bind(&scope.id).fetch_optional(&mut *self.connection).await?;
		Ok(active.unwrap_or(spec.default_on))
	}

	/// Evaluates required switches from each dependant's resolved scope.
	pub(super) async fn active(
		&mut self,
		id: &AppPath,
		scope: &PluginScope,
	) -> Result<bool, PluginError> {
		let mut pending = vec![(id.clone(), scope.clone())];
		let mut visited = HashSet::new();
		while let Some((owner, from)) = pending.pop() {
			let Some(app) = self.service.runtime.active_apps().definition(&owner) else {
				return Ok(false);
			};
			let Some(plugin) = &app.manifest.plugin else {
				continue;
			};
			let Some(at) = self.at(&from, &plugin.scope).await? else {
				return Ok(false);
			};
			if !visited.insert((owner.clone(), at.clone())) {
				continue;
			}
			if !self.own(&owner, plugin, &at).await? {
				return Ok(false);
			}
			pending.extend(
				required(&owner, &app.manifest)
					.into_iter()
					.map(|dependency| (dependency, at.clone())),
			);
		}
		Ok(true)
	}

	/// Checks dependencies before attempting to create or change an active switch.
	pub(super) async fn require_dependencies(
		&mut self,
		owner: &AppPath,
		manifest: &AppManifest,
		scope: &PluginScope,
	) -> Result<(), PluginError> {
		for dependency in required(owner, manifest) {
			if !self.active(&dependency, scope).await? {
				return Err(PluginError::Dependency(format!(
					"activate {dependency} first"
				)));
			}
		}
		Ok(())
	}

	/// Refuses a withdrawal while an admitted dependant requires an active switch here or inside it.
	pub(super) async fn check_dependants(
		&mut self,
		id: &AppPath,
		scope: &PluginScope,
	) -> Result<(), PluginError> {
		for (owner, app) in self.service.runtime.active_apps().definitions() {
			let Some(plugin) = &app.manifest.plugin else {
				continue;
			};
			if !required(owner, &app.manifest).contains(id) {
				continue;
			}
			let within = if plugin.scope == scope.kind {
				self.own(owner, plugin, scope).await?
			} else {
				self.has_child_activation(owner, plugin, scope).await?
			};
			if within {
				return Err(PluginError::Dependency(format!("deactivate {owner} first")));
			}
		}
		Ok(())
	}

	/// Resolves explicit descendant switches in bounded pages over the canonical scoped identifier.
	async fn has_child_activation(
		&mut self,
		owner: &AppPath,
		plugin: &PluginSpec,
		scope: &PluginScope,
	) -> Result<bool, PluginError> {
		const PAGE_SIZE: usize = 128;
		let mut after = String::new();
		loop {
			let rows: Vec<String> = sqlx::query_scalar(
				"SELECT CAST(scope_id AS CHAR CHARACTER SET utf8mb4) FROM db3_app_plugin_activations
				 WHERE app_id=? AND scope_type=? AND active=1 AND scope_id>?
				 ORDER BY scope_id LIMIT ?",
			).bind(owner.as_str()).bind(&plugin.scope).bind(&after).bind(PAGE_SIZE as u32)
				.fetch_all(&mut *self.connection).await?;
			for id in &rows {
				let child = PluginScope::new(&plugin.scope, id);
				if self.at(&child, &scope.kind).await?.as_ref() == Some(scope) {
					return Ok(true);
				}
			}
			if rows.len() < PAGE_SIZE {
				return Ok(false);
			}
			after = rows.into_iter().last().expect("nonempty page");
		}
	}
}
