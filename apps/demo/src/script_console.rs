//! Live app bindings for the Notes terminal without a listener or queue worker.

use std::{collections::BTreeMap, sync::Arc};

use db3_app::apps::AppManager;
use db3_app::cache::Cache;
use db3_app::cli::{ScriptConsole, ScriptMethod};
use db3_app::{App, AppOptions};
use tokio::io::{BufReader, BufWriter};

use super::{DemoApplication, DemoResult, designed_tables::DesignedTables, schema, workspaces};

impl DemoApplication {
	/// Opens the configured database for one script console and awaits shutdown on exit.
	pub async fn serve_script_console(
		database_url: &str,
		webhooks: bool,
		recovery: bool,
	) -> DemoResult {
		Self::serve_script_console_with_cache(database_url, webhooks, recovery, None).await
	}

	/// Opens a console with the same configured cache provider as the running application.
	pub async fn serve_script_console_with_cache(
		database_url: &str,
		webhooks: bool,
		recovery: bool,
		cache: Option<Arc<Cache>>,
	) -> DemoResult {
		let host = App::new(AppOptions {
			database_url: Some(database_url.into()),
			database_connections: Some(2),
			..Default::default()
		})?;
		if let Some(cache) = cache {
			host.provide(cache).map_err(std::io::Error::other)?;
		}
		let result: DemoResult = async {
			let database = host.db().await?;
			let model = schema::model()?;
			let designs = DesignedTables::load()?;
			let definitions = workspaces::catalogue(
				schema::definition(model.clone(), webhooks, recovery)?,
				&designs,
			)?;
			let manager = Arc::new(AppManager::new(database.as_ref().clone(), definitions));
			let apps: ScriptMethod = Arc::new(move |_| {
				let manager = manager.clone();
				Box::pin(async move {
					let apps = manager
						.describe()
						.await
						.map_err(|error| error.to_string())?;
					serde_json::to_value(Self::feature_inventory(apps))
						.map_err(|error| error.to_string())
				})
			});
			let check_database = database.clone();
			let check: ScriptMethod = Arc::new(move |_| {
				let database = check_database.clone();
				Box::pin(async move {
					schema::model_status(&database, webhooks, recovery)
						.await
						.map_err(|error| error.to_string())
				})
			});
			let cache = host.cache()?;
			let forget: ScriptMethod = Arc::new(move |value| {
				let cache = Arc::clone(&cache);
				Box::pin(async move {
					let key = value.as_str().ok_or("a nonempty cache key is required")?;
					cache.forget(key).await.map(serde_json::Value::Bool).map_err(|error| error.to_string())
				})
			});
			let storage = super::script_storage::console_storage();
			ScriptConsole {
				directory: host.directory().display().to_string(),
				database: database.as_ref().clone(),
				models: BTreeMap::from([("Note".into(), model)]),
				methods: BTreeMap::from([
					("apps:list".into(), apps),
					("cache:forget".into(), forget),
					("db:check".into(), check),
					("storage:disks".into(), super::script_storage::disk_inventory_method(storage.clone())),
					("storage:local".into(), super::script_storage::local_storage_method(storage.clone())),
					("storage:list".into(), super::script_storage::list_files_method(storage.clone())),
					("storage:delete".into(), super::script_storage::delete_file_method(storage)),
				]),
			}
			.serve(
				BufReader::new(tokio::io::stdin()),
				BufWriter::new(tokio::io::stdout()),
			)
			.await?;
			Ok(())
		}
		.await;
		let closed = host.close().await;
		result?;
		closed?;
		Ok(())
	}
}
