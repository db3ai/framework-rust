//! Recursively composed feature apps sharing one host runtime.
//!
//! Catalogue validation and activation are in-process operations. They do not
//! install packages, run migrations, start workers, or persist enablement.

mod browser;
mod definition;
mod installation;
mod inventory;
mod lifecycle;
mod maintenance_command;
mod managed_host;
mod model_migrations;
mod navigation;
mod path;
mod plugins;
mod registry;
mod route_call;
mod route_contract;
mod route_download;
mod route_input;
mod route_mcp;
mod route_reference;
mod route_request;
mod route_tools;
mod route_upload;
mod route_resumable_upload;
mod runtime_adapters;

pub use browser::{BrowserAsset, BrowserClientBundle, BrowserClientDeclaration, PublishedClient};
pub use definition::{
	ActionDefinition, AppDefinition, AppManifest, ClientEntry, JobDefinition, ModelDefinition,
	NavigationItem, ScheduleDefinition,
};
pub(crate) use installation::MaintenanceGuard;
pub use installation::{
	AppManagementError, AppManager, InstallationMigrationResult, InstallationState, InstallationStatus,
	MigrationBaseline, MigrationRepair, RecoveryConfirmation, RollbackRepair, RuntimePermit, RuntimeSession,
};
pub use inventory::{
	AppInventory, InventoryFrequency, InventoryManifest, InventoryMetadata, InventoryModel,
	InventoryPlugin, InventoryRoute, InventorySchedule,
};
pub use lifecycle::{AppLifecycle, AppStartContext, LifecycleFuture, LifecycleResult};
pub use maintenance_command::AppMaintenanceCommand;
pub use model_migrations::{make_app_migration, ModelMigrations};
pub use managed_host::{
	AppAction, GenerationHook, HostFuture, HostLease, ManagedGeneration, ManagedHost,
	ManagedHostError,
};
pub use path::AppPath;
pub use navigation::{AppMenuItem, AppNavigation, Navigation, NavigationBadge, NavigationContext, NavigationDecision,
	NavigationFuture, NavigationProvider, NavigationResult};
pub use plugins::{
	PluginChange, PluginError, PluginHooks, PluginOptions, PluginParentFuture, PluginScope,
	PluginSpec, PluginState, Plugins,
};
pub use registry::{
	ActiveApps, AppDescription, Apps, RegisteredJob, RegisteredMigrations, RegisteredModel,
	RegisteredSchedule,
};
pub use route_contract::{RouteContract, RouteInput, RouteRisk, RouteUpload};
pub use route_download::send_route_file;
pub use route_call::{RouteActor, RouteCall, RouteCaller, RouteFailure, RouteResult, RouteToolAnswer, call_route_tool};
pub use route_input::{RouteArguments, RouteInputIssue};
pub use route_mcp::{RouteMcpOptions, route_mcp};
pub use route_reference::{OpenApiInfo, OpenApiOptions, route_open_api, route_reference, route_reference_for_routes};
pub use route_request::read_route_request;
pub use route_tools::{RouteTool, RouteToolOptions, ToolAnnotations, route_tools};
pub use route_upload::{StreamUpload, receive_route_upload, serve_stream_route_upload};
pub use route_resumable_upload::{ResumableRouteUpload, is_resumable_route_upload, serve_resumable_route_upload, serve_resumable_stream_route_upload};

/// Invalid app metadata, dependency selection, or contribution composition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppError {
	message: String,
}

impl AppError {
	/// Creates a diagnostic for trusted bootstrap and administration boundaries.
	pub(crate) fn new(message: impl Into<String>) -> Self {
		Self {
			message: message.into(),
		}
	}
}

impl std::fmt::Display for AppError {
	/// Formats the definition error without formatting executable handlers.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(&self.message)
	}
}

impl std::error::Error for AppError {}

#[cfg(test)]
mod tests;
