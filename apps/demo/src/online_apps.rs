//! Notes' verified administrator policy and single-process managed web role.

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::post, Json, Router};
use db3_app::apps::{
	AppAction, AppManagementError, GenerationHook, ManagedGeneration, ManagedHost, ManagedHostError,
};
use db3_app::auth::{Auth, AuthError, Identity};
use db3_app::db::Database;
use db3_app::queue::Cancellation;
use db3_app::security::ScryptPasswordHash;
use db3_demo::{session_token_header, DemoResult};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

use super::{configure_role, notes_cache, shutdown_signal, web_routes, NotesStartup, Role};

const ADMIN_SESSION_AGE: Duration = Duration::from_secs(15 * 60);

/// Keeps administrator verification available while the application generation is drained.
struct Administration {
	host: Arc<ManagedHost<Router>>,
	auth: Auth,
	administrator: Administrator,
	origin: String,
	features: BTreeSet<String>,
}

/// Verified account configured by the Notes host for online maintenance.
#[derive(Clone)]
pub(super) struct Administrator {
	id: String,
	email: String,
}

/// Starts the standard Notes application behind a stable, opt-in management listener.
pub(super) async fn serve(startup: NotesStartup, listener: TcpListener) -> DemoResult {
	let origin = match &startup.origin {
		Some(origin) => origin.origin().ascii_serialization(),
		None => format!("http://{}", listener.local_addr()?),
	};
	let id = std::env::var("APP_ADMIN_USER_ID")
		.unwrap_or_default()
		.trim()
		.to_owned();
	if !ulid::Ulid::from_string(&id).is_ok_and(|value| value.to_string() == id) {
		return Err("online app management requires an APP_ADMIN_USER_ID user ULID".into());
	}
	let email = std::env::var("APP_ADMIN_EMAIL")
		.unwrap_or_default()
		.trim()
		.to_owned();
	let database = Database::connect(&startup.database, 2).await?;
	let auth = Auth::new(
		database,
		Default::default(),
		Arc::new(ScryptPasswordHash::default()),
	)?;
	if !auth
		.find_user(&id)
		.await?
		.is_some_and(|user| allows(&user, &id, &email))
	{
		return Err("online app management requires a provisioned, verified administrator".into());
	}
	let administrator = Administrator { id, email };
	let startup = Arc::new(startup);
	let generation = generation(&startup, &origin, &administrator).await?;
	let features = generation
		.manager
		.catalogue()
		.into_iter()
		.filter(|app| app.path.as_str() != "demo")
		.map(|app| app.path.to_string())
		.collect();
	let build_origin = origin.clone();
	let build_admin = administrator.clone();
	let host = ManagedHost::new(
		generation,
		move || {
			let startup = startup.clone();
			let origin = build_origin.clone();
			let administrator = build_admin.clone();
			Box::pin(async move { self::generation(&startup, &origin, &administrator).await })
		},
		Duration::from_secs(30),
	);
	let control = Router::new()
		.route("/api/app-management/{id}/{action}", post(manage))
		.with_state(Arc::new(Administration {
			host: host.clone(),
			auth,
			administrator,
			origin: origin.clone(),
			features,
		}));
	let router = db3_http_axum::managed_router(host.clone()).merge(control);
	let stop = Cancellation::new();
	println!("db3 Rust demo ready at {origin}");
	let server = db3_http_axum::serve_router(listener, router, stop.clone());
	tokio::pin!(server);
	let (served, closed) = tokio::select! {
		served = &mut server => (served, host.close().await),
		_ = shutdown_signal() => {
			stop.cancel();
			tokio::join!(server, host.close())
		}
	};
	served?;
	closed?;
	Ok(())
}

/// Rebuilds the normal web router and binds its service shutdown to this installation snapshot.
async fn generation(startup: &NotesStartup, origin: &str, administrator: &Administrator) -> DemoResult<ManagedGeneration<Router>> {
	let app = startup.start(Role::Web).await?;
	let routes = async {
		configure_role(&app, Role::Web, Some(notes_cache().await?), false)?;
		#[allow(unused_mut)]
		let mut routes = web_routes(&app, origin, startup.workflow.as_deref(), Some(administrator))?;
		#[cfg(not(feature = "redis-queue"))]
		super::reject_unlinked_preview_queue()?;
		#[cfg(feature = "redis-queue")]
		let previews = db3_demo::NotePreviews::open_configured(app.services.clone()).await?;
		#[cfg(feature = "redis-queue")]
		if let Some(previews) = &previews {
			if let Err(error) = previews.mount(&mut routes, origin) {
				previews.close().await;
				return Err(error);
			}
		}
		Ok((routes, {
			let dispose: GenerationHook = Arc::new({
				let app = app.clone();
				move || {
					let app = app.clone();
					#[cfg(feature = "redis-queue")]
					let previews = previews.clone();
					Box::pin(async move {
						#[cfg(feature = "redis-queue")]
						if let Some(previews) = previews {
							previews.close().await;
						}
						app.close().await
					})
				}
			});
			dispose
		}))
	}
	.await;
	let (routes, dispose) = match routes {
		Ok(routes) => routes,
		Err(error) => {
			app.close().await?;
			return Err(error);
		}
	};
	let sockets = app.clone();
	Ok(ManagedGeneration {
		manager: app.manager.clone(),
		runtime: app.runtime.clone(),
		service: db3_http_axum::axum_router(app.host.clone(), routes, db3_demo::NOTES_BODY_LIMIT),
		quiesce: Some(Arc::new(move || {
			let app = sockets.clone();
			Box::pin(async move {
				app.close_sockets().await;
				Ok(())
			})
		})),
		dispose: Some(dispose),
	})
}

/// Checks the exact provisioned identity and its current email verification.
fn allows(user: &Identity, id: &str, email: &str) -> bool {
	user.id == id
		&& user.email_verified_at.is_some()
		&& (email.is_empty() || user.email.eq_ignore_ascii_case(email))
}

/// Mounts the authenticated, uncached app inventory in the current Notes generation.
pub(super) fn mount_catalogue(
	router: &mut db3_app::http::Router,
	app: &db3_demo::DemoApplication,
	administrator: Option<&Administrator>,
) -> DemoResult {
	let auth = app.services.auth.clone();
	let manager = app.manager.clone();
	let runtime = app.runtime.clone();
	let administrator = administrator.cloned();
	router.route(db3_app::http::Method::Get, "/api/apps", move |request, _| {
		let auth = auth.clone();
		let manager = manager.clone();
		let runtime = runtime.clone();
		let administrator = administrator.clone();
		async move {
			let token = request.headers.get("cookie").and_then(|cookie| session_token_header(cookie));
			let Some(token) = token else {
				return Ok(catalogue_reply(401, json!({ "message": "Please sign in." })));
			};
			let can_manage = match catalogue_viewer(&auth, &token, administrator.as_ref()).await {
				Ok(Some(can_manage)) => can_manage,
				Ok(None) => return Ok(catalogue_reply(401, json!({ "message": "Please sign in." }))),
				Err(error) => {
					eprintln!("Notes app catalogue authentication failed: {error}");
					return Ok(catalogue_reply(503, json!({ "message": "Apps are unavailable." })));
				}
			};
			match manager.describe_running(&runtime).await {
				Ok(items) => Ok(catalogue_reply(200, json!({
					"apps": db3_demo::DemoApplication::feature_inventory(items), "canManage": can_manage,
				}))),
				Err(error) => {
					eprintln!("Notes app catalogue unavailable: {error}");
					Ok(catalogue_reply(503, json!({ "message": "Apps are unavailable." })))
				}
			}
		}
	})?;
	Ok(())
}

/// Checks the management decision using the same recent-session policy as mutations.
async fn catalogue_viewer(auth: &Auth, token: &str, administrator: Option<&Administrator>) -> Result<Option<bool>, AuthError> {
	if let Some(administrator) = administrator {
		match auth.authenticate_recent_token(token, ADMIN_SESSION_AGE).await {
			Ok(user) => return Ok(user.map(|identity| allows(&identity, &administrator.id, &administrator.email))),
			Err(AuthError::SessionStale) => {}
			Err(error) => return Err(error),
		}
	}
	Ok(auth.authenticate_token(token).await?.map(|_| false))
}

/// Prevents shared caches from retaining a viewer's catalogue or management eligibility.
fn catalogue_reply(status: u16, data: Value) -> db3_app::http::Response {
	let mut response = db3_app::http::Response::json(status, data.to_string());
	response.headers.insert("cache-control".into(), "private, no-store".into());
	response
}

/// Resolves administrator identity and admits only an allowlisted action on an optional feature.
async fn manage(
	State(control): State<Arc<Administration>>,
	Path((id, action)): Path<(String, String)>,
	headers: HeaderMap,
) -> Response {
	let mut origins = headers.get_all(header::ORIGIN).iter();
	if origins.next().and_then(|value| value.to_str().ok()) != Some(control.origin.as_str())
		|| origins.next().is_some()
	{
		return failure(StatusCode::FORBIDDEN, "Request origin is not allowed.");
	}
	let Some(token) = headers
		.get(header::COOKIE)
		.and_then(|value| value.to_str().ok())
		.and_then(session_token_header)
	else {
		return failure(StatusCode::UNAUTHORIZED, "Please sign in.");
	};
	let forbidden = || {
		failure(
			StatusCode::FORBIDDEN,
			"App management requires the configured administrator and a recent sign-in.",
		)
	};
	match control
		.auth
		.authenticate_recent_token(&token, ADMIN_SESSION_AGE)
		.await
	{
		Ok(Some(user)) if allows(&user, &control.administrator.id, &control.administrator.email) => {}
		Ok(Some(_)) | Err(AuthError::SessionStale) => return forbidden(),
		Ok(None) => return failure(StatusCode::UNAUTHORIZED, "Please sign in."),
		Err(error) => {
			eprintln!("Notes app administrator authentication failed: {error}");
			return failure(StatusCode::INTERNAL_SERVER_ERROR, "App management failed.");
		}
	}
	let Some(action) = AppAction::parse(&action) else {
		return failure(StatusCode::BAD_REQUEST, "Unknown app action.");
	};
	if !control.features.contains(&id) {
		return failure(StatusCode::NOT_FOUND, "App not found.");
	}
	match control.host.manage_description(action, &id).await {
		Ok(items) => private_json(StatusCode::OK, json!({ "apps": db3_demo::DemoApplication::feature_inventory(items) })),
		Err(
			ManagedHostError::Busy
			| ManagedHostError::Operation(
				AppManagementError::RuntimesPresent | AppManagementError::MaintenanceBusy,
			),
		) => failure(
			StatusCode::CONFLICT,
			"App management requires one idle management operation and one running process.",
		),
		Err(ManagedHostError::Operation(AppManagementError::ExpansionPending { .. })) => failure(
			StatusCode::CONFLICT,
			"Finish the pending app expansion before online management.",
		),
		Err(ManagedHostError::Deadline | ManagedHostError::Unavailable) => failure(
			StatusCode::SERVICE_UNAVAILABLE,
			"Apps are changing. Try again shortly.",
		),
		Err(error) => {
			eprintln!("Notes app management failed: {error}");
			failure(StatusCode::INTERNAL_SERVER_ERROR, "App management failed.")
		}
	}
}

/// Returns the common Notes error envelope without operator diagnostics.
fn failure(status: StatusCode, message: &str) -> Response {
	private_json(status, json!({ "message": message }))
}

/// Prevents intermediary caching of results from the authenticated control route.
fn private_json(status: StatusCode, value: Value) -> Response {
	(
		status,
		[
			(header::CACHE_CONTROL, "no-store"),
			(header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
		],
		Json(value),
	)
		.into_response()
}
