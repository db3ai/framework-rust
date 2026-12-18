//! Framework HTTP actions, authorized live invalidations and shared Vue delivery.

use super::*;
use db3_app::apps::{ActionDefinition, AppDefinition};
use db3_app::auth::{AuthError, TokenOptions};
use db3_app::db::Value as FieldValue;
use db3_app::http::{register_health_route, BufferedBodyFormat, HttpError, HttpErrorBoundary, Method, Request, Response, Router};
use db3_app::queue::DispatchRequest;
use db3_app::ssr::{
	DocumentHead, DocumentTemplate, PageOptions, RenderRequest, Renderer, ViteSsrManifest, ViteSsrManifestOptions,
};
use db3_app::storage::read_bounded;
use db3_app::validation::{assert_valid, Rule, Rules};
#[cfg(feature = "vue-ssr")]
use db3_ssr_vue::{VueOptions, VueRenderer};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

const VUE_BUILD: &str = "db3-demo-v1";

/// Registers reusable app contributions through the same contracts as an installed package.
pub(super) fn actions(definition: &mut AppDefinition, services: Arc<DemoServices>) -> DemoResult {
	for (method, controller, action) in [
		(Method::Get, "workspace", "show"),
		(Method::Post, "session", "create"),
		(Method::Post, "note", "create"),
		(Method::Post, "note", "summarize"),
		(Method::Post, "ai", "ask"),
		(Method::Post, "media", "create"),
		(Method::Get, "media", "download"),
		(Method::Post, "flow", "run"),
		(Method::Get, "serialization", "export"),
	] {
		let services = Arc::clone(&services);
		definition.actions.push(ActionDefinition::new(
			method,
			controller,
			action,
			move |request, host| {
				let services = Arc::clone(&services);
				async move {
					let result = services
						.auth
						.run(action_request(
							&services, controller, action, &request, &host,
						))
						.await;
					match result {
						Ok(mut response) => {
							response
								.headers
								.insert("cache-control".into(), "private, no-store".into());
							Ok(response)
						}
						Err(failure) => {
							let _ = services.log.write(
								Level::Error,
								"Demo action failed",
								BTreeMap::from([
									("action".into(), json!(format!("{controller}/{action}"))),
									("error".into(), json!(failure.to_string())),
								]),
							);
							let _ = services.log.flush().await;
							Ok(error(500, "The workspace action could not complete."))
						}
					}
				}
			},
		)?);
	}
	Ok(())
}
/// Returns a structured safe public error with an explicit noncacheable policy.
fn error(status: u16, message: &str) -> Response {
	let mut response = Response::json(status, json!({"message":message}).to_string());
	response
		.headers
		.insert("cache-control".into(), "no-store".into());
	response
}
/// Parses JSON under the HTTP adapter's request limit without trusting extra identity fields.
fn input(request: &Request) -> DemoResult<Value> {
	Ok(serde_json::from_slice(&request.body)?)
}
/// Executes one application-owned action using canonical account ownership.
async fn action_request(
	services: &DemoServices,
	controller: &str,
	action: &str,
	request: &Request,
	host: &App,
) -> DemoResult<Response> {
	if controller == "session" && action == "create" {
		let input = input(request)?;
		let rules = Rules::from([
			("email".into(), vec![Rule::Required, Rule::Email]),
			("password".into(), vec![Rule::Required, Rule::String]),
		]);
		if assert_valid(&input, &rules).is_err() {
			return Ok(error(422, "Enter a valid email and password."));
		}
		let issued = match services
			.auth
			.issue_token_for_password(
				input["email"].as_str().unwrap(),
				input["password"].as_str().unwrap(),
				TokenOptions::default(),
			)
			.await
		{
			Ok(Some(issued)) => issued,
			Ok(None) => return Ok(error(401, "The email or password was not accepted.")),
			Err(failure) => return match super::two_factor_routes::factor_sign_in(failure) {
				Ok(response) => Ok(response),
				Err(failure) => Err(failure.into()),
			},
		};
		let mut response = Response::json(200, json!({"user":issued.user}).to_string());
		let secure = if request.headers.get("origin").is_some_and(|origin| origin.starts_with("https://")) {
			"; Secure"
		} else {
			""
		};
		response.headers.insert(
			"set-cookie".into(),
			format!(
				"db3_demo_session={}; Path=/; HttpOnly; SameSite=Strict; Max-Age=86400{secure}",
				issued.token
			),
		);
		response
			.headers
			.insert("cache-control".into(), "no-store".into());
		return Ok(response);
	}
	let user = services.viewer(request).await?;
	if controller == "workspace" {
		return Ok(Response::json(
			200,
			services.workspace(user).await?.to_string(),
		));
	}
	let Some(user) = user else {
		return Ok(error(401, "Sign in to the demo workspace."));
	};
	match (controller, action) {
		("note", "create") => {
			let input = input(request)?;
			let rules = Rules::from([
				(
					"title".into(),
					vec![Rule::Required, Rule::String, Rule::MaxLength(120)],
				),
				(
					"body".into(),
					vec![Rule::Required, Rule::String, Rule::MaxLength(20000)],
				),
			]);
			if assert_valid(&input, &rules).is_err()
				|| ["title", "body"].iter().any(|field| input[*field].as_str().is_none_or(|text| text.trim().is_empty()))
			{
				return Ok(error(422, "A title and note body are required."));
			}
			let Some(note) = super::note_routes::create(
				services, host, &user.id, input["title"].as_str().unwrap().trim(),
				input["body"].as_str().unwrap().trim(),
			).await? else {
				return Ok(error(401, "Sign in to the demo workspace."));
			};
			Ok(Response::json(201, note.to_string()))
		}
		("note", "summarize") => {
			let input = input(request)?;
			let Some(id) = input["id"].as_str() else {
				return Ok(error(422, "Choose a note."));
			};
			if services
				.model
				.query(&services.database)
				.where_eq("id", FieldValue::Text(id.into()))?
				.where_eq("owner", FieldValue::Text(user.id.clone()))?
				.first()
				.await?
				.is_none()
			{
				return Ok(error(404, "Note unavailable."));
			}
			let mut job = DispatchRequest::new(
				AppPath::new("demo")?,
				"demo.summarize",
				1,
				json!({"id":id,"user":user.id}),
			);
			job.idempotency_key = Some(format!("summary:{id}"));
			let job_id = services.queue()?.dispatch(job).await?;
			sqlx::query(
				"UPDATE demo_notes SET status='queued' WHERE id=? AND owner=? AND status='saved'",
			)
			.bind(id)
			.bind(&user.id)
			.execute(services.database.executor())
			.await?;
			Ok(Response::json(202, json!({"job_id":job_id}).to_string()))
		}
		("ai", "ask") => {
			let input = input(request)?;
			let Some(prompt) = input["prompt"]
				.as_str()
				.filter(|value| !value.trim().is_empty() && value.len() <= 10000)
			else {
				return Ok(error(422, "Enter a prompt up to 10,000 bytes."));
			};
			let result = services
				.agent
				.run(
					prompt,
					CallContext {
						user: Some(user.id),
						scope: Some("demo".into()),
						operation: "demo.workspace.agent".into(),
						..Default::default()
					},
				)
				.await?;
			Ok(Response::json(200, serde_json::to_vec(&result)?))
		}
		("media", "create") => {
			let input = input(request)?;
			let name = input["name"].as_str().ok_or("file name missing")?;
			let bytes: Vec<u8> = serde_json::from_value(input["bytes"].clone())?;
			if bytes.len() > 1024 * 1024 {
				return Ok(error(413, "Files are limited to 1 MB."));
			}
			let library = services
				.media
				.library_for("user", &user.id, "files", "Workspace files")
				.await?;
			let file = services
				.media
				.store_file(
					&library,
					name,
					input["mime_type"]
						.as_str()
						.unwrap_or("application/octet-stream"),
					Box::pin(std::io::Cursor::new(bytes)),
					1024 * 1024,
				)
				.await?;
			services
				.media
				.attach_file(&library, &file.id, "", None)
				.await?;
			Ok(Response::json(
				201,
				json!({"id":file.id,"name":file.name,"size":file.size}).to_string(),
			))
		}
		("media", "download") => {
			let id = request
				.query
				.as_deref()
				.and_then(|query| query.split('&').find_map(|pair| pair.strip_prefix("id=")))
				.ok_or("file ID missing")?;
			let library_id: Option<String> = sqlx::query_scalar("SELECT f.library_id FROM db3_media_files f
				JOIN db3_media_libraries l ON l.id=f.library_id WHERE f.id=? AND l.scope_type='user' AND l.scope_id=? AND f.status='ready'")
				.bind(id).bind(&user.id).fetch_optional(services.database.executor()).await?;
			let Some(library_id) = library_id else { return Ok(error(404, "File not found.")); };
			let library = services.media.library(&library_id).await?;
			let file = services.media.file(&library, id).await?;
			let body =
				read_bounded(services.media.read_file(&library, id).await?, 1024 * 1024).await?;
			Ok(Response {
				status: 200,
				headers: BTreeMap::from([
					("content-type".into(), "application/octet-stream".into()),
					(
						"content-disposition".into(),
						format!("attachment; filename=\"{}\"", file.id),
					),
					("cache-control".into(), "private, no-store".into()),
					("x-content-type-options".into(), "nosniff".into()),
				]),
				body,
			})
		}
		("flow", "run") => {
			let input = input(request)?;
			let text = input["text"]
				.as_str()
				.filter(|text| !text.trim().is_empty() && text.len() <= 10000)
				.ok_or("flow text missing")?;
			let run = services
				.flows
				.start(
					&services.flow_id,
					BTreeMap::from([("text".into(), json!(text))]),
				)
				.await?;
			let run = services.flows.run_inline(&run.id).await?;
			Ok(Response::json(
				200,
				json!({"id":run.id,"status":run.status,"output":run.output}).to_string(),
			))
		}
		("serialization", "export") => {
			let serializer = db3_app::serialization::Serializer::default();
			serializer
				.registry
				.register::<Export>("demo.notes.export", |state| state.scalar_json().map(Export))?;
			let payload = serializer.serialize(&Export(json!(services.notes(&user.id).await?)))?;
			let restored = serializer
				.deserialize::<Export>(&payload, &services.database)
				.await?;
			Ok(Response::json(
				200,
				json!({"envelope":payload,"restored":restored.0}).to_string(),
			))
		}
		_ => Ok(error(404, "Action unavailable.")),
	}
}
/// Registered constructor-state export used to exercise portable serialization.
struct Export(Value);
impl db3_app::serialization::Serializable for Export {
	/// Publishes only the already-authorized JSON projection of exported notes.
	fn constructor_state(
		&self,
	) -> Result<db3_app::serialization::RuntimeValue, db3_app::serialization::SerializationError> {
		Ok(self.0.clone().into())
	}
}

/// Selects a current Vite server entry in development or the embedded release renderer and asset manifest.
fn vue_delivery() -> DemoResult<Option<(Arc<dyn Renderer>, String, ViteSsrManifest)>> {
	#[cfg(unix)]
	if let Some(socket) = std::env::var_os("DB3_VITE_RENDER_SOCKET").filter(|value| !value.is_empty()) {
		let renderer = db3_app::ssr::ViteDevelopmentRenderer::new(socket)?;
		let client = if std::path::Path::new("apps/demo/client/entry-client.js").is_file() { "apps/demo/client" } else { "client" };
		let assets = format!("<script type=\"module\" src=\"/_db3/vite/@vite/client\"></script><link rel=\"stylesheet\" href=\"/_db3/vite/{client}/style.css\"><script type=\"module\" src=\"/_db3/vite/{client}/entry-client.js\"></script>");
		return Ok(Some((Arc::new(renderer), assets, ViteSsrManifest::default())));
	}
	#[cfg(feature = "vue-ssr")]
	{
		let renderer = VueRenderer::new(include_str!("../assets/server.js"), VUE_BUILD, VueOptions::default())?;
		let manifest = serde_json::from_str(include_str!("../assets/ssr-manifest.json"))?;
		Ok(Some((Arc::new(renderer), "<script defer src=\"/assets/client.js\"></script>".into(), manifest)))
	}
	#[cfg(not(feature = "vue-ssr"))]
	Ok(None)
}

/// Serves the Vue workspace with request-local identity and hydration data.
fn mount_vue_page(router: &mut Router, application: &DemoApplication) -> DemoResult {
	let Some((renderer, assets, manifest)) = vue_delivery()? else { return Ok(()); };
	let template = Arc::new(DocumentTemplate::new(
		format!("<!doctype html><html lang=\"en\"><head><meta charset=\"UTF-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><!--db3:head--><link rel=\"icon\" href=\"/assets/favicon.svg\" type=\"image/svg+xml\"></head><body><div id=\"app\"><!--db3:app--></div><!--db3:state-->{assets}</body></html>"),
		VUE_BUILD,
	)?);
	let manifest = Arc::new(manifest);
	let services = Arc::clone(&application.services);
	#[cfg(feature = "vue-ssr")]
	let demo_login = application.demo_login;
	#[cfg(not(feature = "vue-ssr"))]
	let demo_login = false;
	let recovery_enabled = application.recovery_enabled;
	let merge_enabled = application.host.security().is_ok();
	let web_push_enabled = application.web_push_enabled();
	#[cfg(feature = "passkeys")]
	let passkey_enabled = application.services.auth.passkeys_enabled();
	router.route(Method::Get, "/", move |request, _| {
		let services = Arc::clone(&services);
		let renderer = Arc::clone(&renderer);
		let template = Arc::clone(&template);
		let manifest = Arc::clone(&manifest);
		async move {
			let viewer = match services.viewer(&request).await {
				Ok(viewer) => viewer,
				Err(_) => return Ok(error(503, "Workspace unavailable")),
			};
			let mut data = match services.workspace(viewer).await {
				Ok(data) => data,
				Err(_) => return Ok(error(503, "Workspace unavailable")),
			};
			data["demo_login"] = json!(demo_login);
			data["password_recovery_enabled"] = json!(recovery_enabled);
			data["account_merge_enabled"] = json!(merge_enabled);
			data["web_push_enabled"] = json!(web_push_enabled);
			#[cfg(feature = "passkeys")]
			if passkey_enabled {
				data["passkey_enabled"] = json!(true);
			}
			Ok(template
				.render_with_manifest(
					renderer.as_ref(),
					RenderRequest::new("/", data, VUE_BUILD),
					PageOptions {
						title: "db3 Rust workspace".into(),
						..Default::default()
					},
					&DocumentHead::default(),
					&manifest,
					ViteSsrManifestOptions::default(),
				)
				.await
				.response)
		}
	})?;
	Ok(())
}

/// Admits browser writes before payload reads and leaves matched machine inputs to their verifier.
fn admit_request(request: &Request, route: Option<&str>, origin: &str) -> Result<BufferedBodyFormat, Response> {
	if matches!(request.method, Method::Get | Method::Head | Method::Options)
		|| matches!(route, Some(
			"/_db3/flows/:flow/:trigger"
			| "/_db3/flows/:flow/:trigger/form"
			| super::note_billing_webhook::PATH
			| super::workspace_api::MCP_PATH
			| super::realtime_relay::PUBLISH_PATH
			| super::realtime_relay::QUEUE_PATH
		))
	{
		return Ok(BufferedBodyFormat::Raw);
	}
	if request.headers.get("origin").is_none_or(|given| given != origin) {
		let mut response = error(403, "Request origin is not allowed.");
		response.headers.insert("x-content-type-options".into(), "nosniff".into());
		response.headers.insert("x-frame-options".into(), "DENY".into());
		response.headers.insert("referrer-policy".into(), "same-origin".into());
		return Err(response);
	}
	Ok(if route.is_some() { BufferedBodyFormat::Json } else { BufferedBodyFormat::Raw })
}

/// Mounts framework actions, recovery pages and the selected Notes presentation.
pub(super) fn router(application: &DemoApplication, origin: &str, workflow: Option<&[u8]>) -> DemoResult<Router> {
	let attachment_limit = super::attachment_routes::parse_attachment_limit(
		application.host.config().get("notes.attachmentMaxBytes").unwrap_or_default(),
	)?;
	let mut router = Router::new();
	let admission_origin = origin.to_owned();
	router.set_request_admission(move |request, route| admit_request(request, route, &admission_origin));
	if std::env::var("DB3_NOTES_HTTP_ERROR_BOUNDARY").ok().as_deref() == Some("1") {
		router.set_http_error_boundary(HttpErrorBoundary::new(&std::env::var("NODE_ENV").unwrap_or_default()));
	} else {
		router.enable_browser_json_formatting();
	}
	let endpoint = url::Url::parse(origin)?;
	super::guide::mount(&mut router, &endpoint)?;
	let loopback = matches!(endpoint.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
	let allow_originless = loopback && endpoint.scheme() == "http";
	let action_origin = origin.to_owned();
	let action_services = Arc::clone(&application.services);
	application.runtime.mount_routes(&mut router, move |owner, request, _| {
		let accepted = request.method == Method::Get || request.headers.get("origin")
			.map_or(allow_originless, |given| given == &action_origin);
		let services = Arc::clone(&action_services);
		async move {
			if !accepted {
				return Err(HttpError { status: 403, message: "Request origin is not allowed.".into() });
			}
			if owner.as_str() == super::workspaces::PLUGIN {
				let actor = services.viewer(&request).await.map_err(|_| HttpError {
					status: 500, message: "The request could not be completed.".into(),
				})?;
				if actor.is_none() {
					return Err(HttpError { status: 401, message: "Please sign in.".into() });
				}
			}
			Ok(request)
		}
	})?;
	register_health_route(&mut router)?;
	let renew_password_session = std::env::var("DB3_NOTES_RENEW_SESSION_ON_PASSWORD_CHANGE").as_deref() == Ok("1");
	super::session_routes::mount(&mut router, Arc::clone(&application.services), origin, renew_password_session)?;
	super::note_routes::mount(&mut router, Arc::clone(&application.services), origin)?;
	super::note_overview::mount(&mut router, Arc::clone(&application.services))?;
	super::note_page::mount(&mut router, Arc::clone(&application.services))?;
	super::note_inbox::mount(&mut router, &application.services, origin)?;
	super::attachment_routes::mount(&mut router, Arc::clone(&application.services), origin, attachment_limit)?;
	super::page_capture::mount(&mut router, Arc::clone(&application.services), origin, attachment_limit)?;
	super::note_generation::mount(&mut router, Arc::clone(&application.services), origin, attachment_limit as u64)?;
	super::notes_stats::mount(&mut router, Arc::clone(&application.services))?;
	super::workspaces::mount(&mut router, Arc::clone(&application.services), Arc::clone(&application.runtime), origin)?;
	super::provider_routes::mount(&mut router, Arc::clone(&application.services), origin, renew_password_session)?;
	super::account_merge::mount(&mut router, Arc::clone(&application.services), origin, application.google_client_id.is_some())?;
	super::account_preferences::mount(&mut router, Arc::clone(&application.services), origin)?;
	super::two_factor_routes::mount(&mut router, Arc::clone(&application.services), origin)?;
	#[cfg(feature = "passkeys")]
	if application.services.auth.passkeys_enabled() {
		super::passkey_routes::mount(&mut router, Arc::clone(&application.services), origin)?;
	}
	super::feature_clients::mount(&mut router, application)?;
	mount_vue_page(&mut router, application)?;
	let recovery_enabled = application.recovery_enabled;
	let mut config = json!({
		"name": "db3 Notes", "aiEnabled": true, "googleClientId": application.google_client_id.as_deref().unwrap_or_default(),
		"passwordRecoveryEnabled": recovery_enabled,
		"accountMergeEnabled": application.host.security().is_ok(),
	});
	if application.web_push_enabled() {
		config["webPushEnabled"] = json!(true);
	}
	#[cfg(feature = "passkeys")]
	if application.services.auth.passkeys_enabled() {
		config["passkeyEnabled"] = json!(true);
	}
	let config = config.to_string();
	router.route(Method::Get, "/api/config", move |_, _| {
		let config = config.clone();
		async move {
			let mut reply = Response::json(200, config);
			reply.headers.insert("cache-control".into(), "no-store".into());
			Ok(reply)
		}
	})?;
	for (path, content_type, bytes) in [
		#[cfg(feature = "vue-ssr")]
		(
			"/assets/client.js",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/client.js").as_slice(),
		),
		#[cfg(feature = "vue-ssr")]
		(
			"/assets/style.css",
			"text/css; charset=utf-8",
			include_bytes!("../assets/style.css").as_slice(),
		),
		#[cfg(feature = "vue-ssr")]
		(
			"/assets/favicon.svg",
			"image/svg+xml",
			include_bytes!("../assets/favicon.svg").as_slice(),
		),
		(
			"/auth/recovery.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/auth/recovery.html").as_slice(),
		),
		(
			"/auth/recovery.css",
			"text/css; charset=utf-8",
			include_bytes!("../assets/auth/recovery.css").as_slice(),
		),
		(
			"/auth/recovery.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/auth/recovery.mjs").as_slice(),
		),
		(
			"/auth/merge.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/auth/merge.html").as_slice(),
		),
		(
			"/auth/merge.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/auth/merge.mjs").as_slice(),
		),
		(
			"/auth/sessions.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/auth/sessions.html").as_slice(),
		),
		(
			"/auth/sessions.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/auth/sessions.mjs").as_slice(),
		),
		#[cfg(feature = "passkeys")]
		(
			"/auth/passkeys.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/auth/passkeys.html").as_slice(),
		),
		#[cfg(feature = "passkeys")]
		(
			"/auth/passkeys.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/auth/passkeys.mjs").as_slice(),
		),
		(
			"/notes/assistant.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/notes/assistant.html").as_slice(),
		),
		(
			"/notes/assistant.css",
			"text/css; charset=utf-8",
			include_bytes!("../assets/notes/assistant.css").as_slice(),
		),
		(
			"/notes/assistant.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/notes/assistant.mjs").as_slice(),
		),
		(
			"/notes/push.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/notes/push.html").as_slice(),
		),
		(
			"/notes/push.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/notes/push.mjs").as_slice(),
		),
		(
			"/notes/rooms.html",
			"text/html; charset=utf-8",
			include_bytes!("../assets/notes/rooms.html").as_slice(),
		),
		(
			"/notes/rooms.css",
			"text/css; charset=utf-8",
			include_bytes!("../assets/notes/rooms.css").as_slice(),
		),
		(
			"/notes/rooms.mjs",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/notes/rooms.mjs").as_slice(),
		),
		(
			"/notes/websocket-client.mjs",
			"text/javascript; charset=utf-8",
			db3_app::websocket::BROWSER_CLIENT_SOURCE.as_bytes(),
		),
		(
			"/push-worker.js",
			"text/javascript; charset=utf-8",
			include_bytes!("../assets/push-worker.js").as_slice(),
		),
	] {
		router.route(Method::Get, path, move |_, _| async move {
			let mut reply = Response {
				status: 200,
				headers: BTreeMap::from([
					("content-type".into(), content_type.into()),
					("cache-control".into(), "no-cache".into()),
					("x-content-type-options".into(), "nosniff".into()),
				]),
				body: bytes.to_vec(),
			};
			if matches!(path, "/auth/merge.html" | "/auth/sessions.html" | "/auth/passkeys.html") {
				reply.headers.insert("content-security-policy".into(), "frame-ancestors 'none'".into());
			}
			if path == "/auth/merge.html" {
				reply.headers.insert("cross-origin-opener-policy".into(), "same-origin-allow-popups".into());
			}
			Ok(reply)
		})?;
	}
	if let Some(source) = workflow {
		super::workflow::mount(&mut router, Arc::clone(&application.services), origin, source)?;
	}
	super::conversations::mount(&mut router, Arc::clone(&application.services), Arc::clone(&application.queued_notes), origin)?;
	super::workspace_file_assistant::mount(&mut router, Arc::clone(&application.services), Arc::clone(&application.queued_notes), origin)?;
	if application.recovery_enabled {
		if !loopback {
			return Err("the Notes recovery outbox requires a local development host".into());
		}
		let services = Arc::clone(&application.services);
		let recovery_origin = origin.to_owned();
		let recovery_provider = application.recovery_provider.clone();
		router.route_with_body_limit(Method::Post, "/api/password/forgot", 32 * 1024, move |request, _| {
			let services = Arc::clone(&services);
			let origin = recovery_origin.clone();
			let provider = recovery_provider.clone();
			async move { Ok(request_password_reset(&services, &origin, &request, provider.as_deref()).await) }
		})?;
	}
	let recovery = Arc::clone(&application.services.auth);
	let recovery_origin = origin.to_owned();
		router.route_with_body_limit(Method::Post, "/api/password/reset", 32 * 1024, move |request, _| {
		let recovery = Arc::clone(&recovery);
		let origin = recovery_origin.clone();
		async move { Ok(reset_password(&recovery, &origin, &request).await) }
	})?;
	mount_sockets(application, &mut router, origin)?;
	Ok(router)
}

/// Accepts an address without resolving whether it identifies an account.
async fn request_password_reset(services: &DemoServices, origin: &str, request: &Request, provider: Option<&str>) -> Response {
	use super::recovery_delivery::{accept, address, RecoveryRequest};
	let mut response = if request.headers.get("origin").map(String::as_str) != Some(origin) {
		error(403, "Request origin is not allowed.")
	} else {
		let email = (request.body.len() <= 32 * 1024)
			.then(|| serde_json::from_slice::<RecoveryRequest>(&request.body).ok())
			.flatten()
			.and_then(|input| address(&input.email));
		match email {
			Some(email) => match accept(services, email, provider).await {
				Ok(()) => Response::json(202, json!({"ok": true}).to_string()),
				Err(_) => error(500, "The request could not be completed."),
			},
			None => error(400, "Check the supplied fields and their length limits."),
		}
	};
	response.headers.insert("cache-control".into(), "no-store".into());
	response
}

/// Redeems a privately issued token without creating a browser session.
async fn reset_password(auth: &db3_app::auth::Auth, origin: &str, request: &Request) -> Response {
	#[derive(serde::Deserialize)]
	#[serde(deny_unknown_fields)]
	struct ResetInput {
		token: String,
		email: Option<String>,
		password: String,
	}

	let fields_error = "Check the supplied fields and their length limits.";
	let mut response = if request.headers.get("origin").map(String::as_str) != Some(origin) {
		error(403, "Request origin is not allowed.")
	} else if request.body.len() > 32 * 1024 {
		error(400, fields_error)
	} else if let Ok(input) = serde_json::from_slice::<ResetInput>(&request.body) {
		if input.token.is_empty() || input.token.len() > 256 ||
			!(12..=128).contains(&input.password.encode_utf16().count()) ||
			input.email.as_ref().is_some_and(|email| email.encode_utf16().count() > 255)
		{
			error(400, fields_error)
		} else {
			let email = input.email.as_deref().map(str::trim).filter(|value| !value.is_empty());
			match auth.reset_password(&input.token, email, &input.password).await {
				Ok(Some(_)) => Response::json(200, json!({"ok": true}).to_string()),
				Ok(None) | Err(AuthError::InvalidInput) => error(400, "The password reset link is invalid or expired."),
				Err(_) => error(500, "The request could not be completed."),
			}
		}
	} else {
		error(400, fields_error)
	};
	response.headers.insert("cache-control".into(), "no-store".into());
	response
}
/// Reads the shared Notes socket budget before applying the framework's related limit validation.
fn notes_socket_limits() -> DemoResult<db3_app::websocket::SocketLimits> {
	use std::time::Duration;

	let mut limits = db3_app::websocket::SocketLimits {
		max_public_connections: 64,
		..Default::default()
	};
	let input = std::env::var("DB3_NOTES_WEBSOCKET_LIMITS").unwrap_or_default();
	if input.is_empty() {
		return Ok(limits);
	}
	let values: BTreeMap<String, usize> = serde_json::from_str(&input)?;
	if values.contains_key("maxConnections") {
		limits.max_public_connections = 0;
	}
	for (name, value) in values {
		let duration = name.ends_with("Ms");
		if value == 0 || value as u64 > 9_007_199_254_740_991 || (duration && value > 2_147_483_647) {
			return Err(format!("invalid Notes WebSocket limit {name:?}").into());
		}
		match name.as_str() {
			"maxConnections" => limits.max_connections = value,
			"maxPublicConnections" => limits.max_public_connections = value,
			"maxPublicConnectionsPerSource" => limits.max_public_connections_per_source = value,
			"maxPayloadBytes" => limits.max_payload_bytes = value,
			"maxBufferedBytes" => limits.max_buffered_bytes = value,
			"maxPendingMessages" => limits.max_pending_messages = value,
			"maxPendingSends" => limits.max_pending_sends = value,
			"authTimeoutMs" => limits.auth_timeout = Duration::from_millis(value as u64),
			"heartbeatMs" => limits.heartbeat = Duration::from_millis(value as u64),
			"shutdownTimeoutMs" => limits.shutdown_timeout = Duration::from_millis(value as u64),
			_ => return Err(format!("unknown Notes WebSocket limit {name:?}").into()),
		}
	}
	Ok(limits)
}

/// Authenticates before local live updates and rechecks the session before every send.
fn mount_sockets(application: &DemoApplication, router: &mut Router, origin: &str) -> DemoResult {
	use db3_app::websocket::{ChannelDefinition, SocketOptions, WebSocketEndpoint, WebSockets};
	let sockets = WebSockets::new(
		Arc::clone(&application.services.auth),
		SocketOptions {
			origins: vec![origin.into()],
			limits: notes_socket_limits()?,
			resolve_token: Some(Arc::new(|request| {
				Box::pin(async move { session_token(&request) })
			})),
			..Default::default()
		},
	)?;
	sockets.mount(
		router,
		"/demo/ws",
		WebSocketEndpoint::new().channel(ChannelDefinition::new(
			"user:{userId}",
			|context| async move {
				context.params.get("userId").map(String::as_str)
					== Some(context.connection.user_id.as_deref().unwrap_or(""))
			},
		)?),
	)?;
	let services = Arc::downgrade(&application.services);
	let conversation_services = services.clone();
	sockets.mount(
		router,
		"/ws/notes",
		WebSocketEndpoint::new()
			.channel(ChannelDefinition::new("notes:{ownerId}", |context| async move {
				context.params.get("ownerId").map(String::as_str) == context.connection.user_id.as_deref()
			})?)
			.channel(ChannelDefinition::new("note:{noteId}", move |context| {
				let services = services.clone();
				async move {
					let (Some(services), Some(owner), Some(note)) = (
						services.upgrade(), context.connection.user_id.as_deref(), context.params.get("noteId"),
					) else {
						return false;
					};
					super::note_routes::valid_id(note) && super::note_routes::find(&services, owner, note).await.is_ok_and(|note| note.is_some())
				}
			})?)
			.channel(ChannelDefinition::new("ai:conversation:{conversationId}:{view}", move |context| {
				let services = conversation_services.clone();
				async move {
					let (Some(services), Some(owner), Some(conversation), Some(view)) = (
						services.upgrade(), context.connection.user_id.as_deref(),
						context.params.get("conversationId"), context.params.get("view"),
					) else { return false };
					super::conversations::authorize_channel(&services, owner, conversation, view).await
				}
			})?),
	)?;
	super::note_routes::mount_session(router, &sockets)?;
	super::note_inbox::mount_socket(router, &sockets)?;
	super::rooms::mount(router, &sockets, &application.services, origin)?;
	if let Some(relay) = application.services.realtime_relay.get() {
		sockets.register_publish_receiver(router, super::realtime_relay::PUBLISH_PATH, relay.token.clone())?;
		application.runtime.queue_wakeups().mount_relay(
			router, super::realtime_relay::QUEUE_PATH, &relay.token, relay.queue_shutdown.clone(),
		)?;
	}
	application
		.services
		.sockets
		.set(Arc::clone(&sockets))
		.map_err(|_| std::io::Error::other("demo sockets already mounted"))?;
	let mut changes = application.services.changed.subscribe();
	let weak = Arc::downgrade(&sockets);
	let task = tokio::spawn(async move {
		loop {
			let change = match changes.recv().await {
				Ok(change) => change,
				Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
				Err(_) => break,
			};
			let Some(sockets) = weak.upgrade() else {
				break;
			};
			if let Some(user) = change["user"].as_str() {
				let _ = sockets
					.publish(&format!("user:{user}"), "changed", json!({}))
					.await;
			}
		}
	});
	application.host.on_close(move || async move {
		task.abort();
		let _ = task.await;
		sockets.close().await;
		Ok(())
	})?;
	Ok(())
}
