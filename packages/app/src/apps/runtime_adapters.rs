//! Request and command adapters that participate in durable runtime draining.

use std::future::Future;
use std::sync::Arc;

use crate::cli::{CommandError, CommandOutput};
use crate::http::{path_parameters, HttpError, Request, Router};
use crate::App;

use super::{AppError, AppPath, PluginOptions, Plugins, RuntimeSession};

impl RuntimeSession {
	/// Mounts installed app actions while retaining a permit through the full request.
	///
	/// The framework router creates a fresh request scope before invoking this
	/// guard. Its scoped permit lives through authorization and action execution,
	/// then drops even when the handler errors or its request future is cancelled.
	/// The host still owns authentication and authorization policy.
	pub fn mount_routes<G, Fut>(
		self: &Arc<Self>,
		router: &mut Router,
		guard: G,
	) -> Result<(), AppError>
	where
		G: Fn(AppPath, Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Request, HttpError>> + Send + 'static,
	{
		self.mount_routes_with_plugins(router, PluginOptions::default(), guard)
	}

	/// Mounts scoped routes with the host's ancestry provider after its request authorization.
	pub fn mount_routes_with_plugins<G, Fut>(
		self: &Arc<Self>,
		router: &mut Router,
		options: PluginOptions,
		guard: G,
	) -> Result<(), AppError>
	where
		G: Fn(AppPath, Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Request, HttpError>> + Send + 'static,
	{
		let session = Arc::clone(self);
		let plugins = Arc::new(Plugins::new(Arc::clone(self), options));
		let guard = Arc::new(guard);
		self.active_apps()
			.mount_action_batch(router, move |owner, request, host| {
				let session = Arc::clone(&session);
				let guard = Arc::clone(&guard);
				let plugins = Arc::clone(&plugins);
				async move {
					let permit = session.enter().map_err(|_| unavailable())?;
					host.request_context()
						.set("db3.apps.runtime_permit", permit)
						.map_err(|_| unavailable())?;
					let request = guard(owner.clone(), request, Arc::clone(&host)).await?;
					if session
						.active_apps()
						.definition(&owner)
						.is_some_and(|app| app.manifest.plugin.is_some())
					{
						let parameters = path_parameters(&host).unwrap_or_default();
						if !plugins
							.allows(&owner, &parameters)
							.await
							.map_err(|_| unavailable())?
						{
							return Err(HttpError {
								status: 404,
								message: "App is unavailable.".into(),
							});
						}
					}
					Ok(request)
				}
			})
	}

	/// Runs one installed app command under a runtime permit without closing the shared host.
	pub async fn execute_command(
		self: &Arc<Self>,
		name: &str,
		arguments: &[String],
		host: Arc<App>,
	) -> Result<CommandOutput, CommandError> {
		let _permit = self
			.enter()
			.map_err(|error| CommandError::Execution(error.to_string()))?;
		let commands = self
			.active_apps()
			.commands()
			.map_err(|error| CommandError::Definition(error.to_string()))?;
		commands.execute(name, arguments, host).await
	}
}

/// Creates a fixed unavailable response without exposing maintenance or database details.
fn unavailable() -> HttpError {
	HttpError {
		status: 503,
		message: "Application is unavailable".into(),
	}
}
