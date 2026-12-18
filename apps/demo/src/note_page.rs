//! Request-scoped HTML for an owned, saved note.

use std::sync::Arc;

use db3_app::http::{path_parameters, record_http_error, Method, Response, Router};
use db3_app::ssr::{
	escape_html_text, DocumentTemplate, PageOptions, RenderFuture, RenderRequest, RenderedApp,
	Renderer,
};

use super::{DemoResult, DemoServices};

const BUILD: &str = "notes-page-v1";
const DOCUMENT: &str = r#"<!doctype html>
<html lang="en">
<head>
	<meta charset="utf-8">
	<meta name="viewport" content="width=device-width, initial-scale=1">
	<title><!--db3:title--></title>
	<meta name="robots" content="noindex, nofollow">
	<style>main{max-width:42rem;margin:2rem auto;padding:0 1rem;font:1rem/1.6 system-ui}h1,p{overflow-wrap:anywhere}.note-body{white-space:pre-wrap}</style>
</head>
<body><!--db3:app--></body>
</html>"#;

/// Renders a previously authorized title and optional note text for one viewer.
struct NotePage<'a> {
	title: &'a str,
	body: Option<&'a str>,
}

impl Renderer for NotePage<'_> {
	/// Writes the read-only view using escaped text and a fixed navigation target.
	fn render<'a>(&'a self, _: &'a RenderRequest) -> RenderFuture<'a> {
		Box::pin(async move {
			let title = escape_html_text(self.title);
			let body = self.body.map_or_else(String::new, |body| {
				format!(r#"<p class="note-body">{}</p>"#, escape_html_text(body))
			});
			Ok(RenderedApp::new(
				format!(r#"<main><a href="/notes/assistant.html">Notes assistant</a><h1>{title}</h1>{body}</main>"#),
				BUILD,
			))
		})
	}
}

/// Mounts the same private HTML route in both Rust Notes build profiles.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>) -> DemoResult {
	let template = Arc::new(DocumentTemplate::server_only(DOCUMENT, BUILD)?);
	router.route(Method::Get, "/notes/:id/view", move |request, host| {
		let services = Arc::clone(&services);
		let template = Arc::clone(&template);
		async move {
			let outcome = async {
				let viewer = services.viewer(&request).await?;
				let id = path_parameters(&host).and_then(|path| path.get("id").cloned());
				let note = match (&viewer, id.as_deref()) {
					(Some(user), Some(id))
						if super::note_routes::valid_id(id) && id.as_bytes()[0] <= b'7' =>
					{
						super::conversations::note_source(&services.database, id, &user.id).await?
					}
					_ => None,
				};
				let (status, title, body) = match &note {
					Some((title, body)) => (200, title.as_str(), Some(body.as_str())),
					None if viewer.is_none() => (401, "Sign in to view this note", None),
					None => (404, "Note not found", None),
				};
				let page = template
					.render(
						&NotePage { title, body },
						RenderRequest::new(request.path, serde_json::Value::Null, BUILD),
						PageOptions {
							status,
							title: title.into(),
							..Default::default()
						},
					)
					.await;
				if let Some(error) = page.error {
					return Err(error.into());
				}
				Ok::<_, Box<dyn std::error::Error + Send + Sync>>(page.response)
			}
			.await;
			let mut response = outcome.unwrap_or_else(|error| {
				record_http_error(&host, error);
				Response::text(500, "Unable to render page")
			});
			response
				.headers
				.insert("cache-control".into(), "private, no-store".into());
			response
				.headers
				.insert("referrer-policy".into(), "no-referrer".into());
			response
				.headers
				.insert("x-content-type-options".into(), "nosniff".into());
			response.headers.insert(
				"content-security-policy".into(),
				"default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'".into(),
			);
			Ok(response)
		}
	})?;
	Ok(())
}
