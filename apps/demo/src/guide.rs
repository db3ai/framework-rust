//! Public Notes guides with canonical metadata on the native router.

use std::collections::BTreeMap;
use std::sync::Arc;

use db3_app::http::{record_http_error, Method, Request, Response, Router};
use db3_app::ssr::{
	escape_html_text, CachePolicy, DocumentHead, DocumentTemplate, HeadAttributes, HeadScript,
	PageOptions, RenderFuture, RenderModulesFuture, RenderRequest, RenderedApp, Renderer,
	ViteSsrManifest, ViteSsrManifestOptions,
};
use db3_app::App;
use serde::Deserialize;
use serde_json::{json, Value};

use super::DemoResult;

const GUIDE: &str = "/guide";
const ASSISTANT: &str = "/guide/notes-assistant";
const NOINDEX: &str = "noindex, nofollow";
const BUILD: &str = "notes-guide-v1";
const GUIDE_STYLE: &str = "client/notes-guide/guide.css";
const ARTICLE_STYLE: &str = "client/notes-guide/article.css";
const ASSETS: &str = "/assets/notes-guide/*file";
const DOCUMENT: &str = r#"<!doctype html>
<html lang="en"><head>
	<meta charset="utf-8">
	<meta name="viewport" content="width=device-width, initial-scale=1">
	<!--db3:head-->
</head><body><!--db3:app--></body></html>"#;

/// Authored public content retained in the Notes release.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GuideCopy {
	index: ArticleCopy,
	assistant: ArticleCopy,
	missing_title: String,
}

/// One item in the Notes guide, with optional instructions for an article.
#[derive(Deserialize)]
struct ArticleCopy {
	title: String,
	description: String,
	#[serde(default)]
	steps: Vec<String>,
}

/// Public file URLs and exact CSS bytes emitted by the same client build.
#[derive(Deserialize)]
struct GuideAssets {
	manifest: ViteSsrManifest,
	files: BTreeMap<String, String>,
}

/// Immutable guide inputs shared by the page and static asset handlers.
struct GuideRuntime {
	template: DocumentTemplate,
	copy: GuideCopy,
	assets: GuideAssets,
	origin: String,
}

/// Renders the already-selected public document body.
struct GuideView<'a> {
	title: &'a str,
	description: Option<&'a str>,
	steps: &'a [String],
	link: &'a str,
	link_text: &'a str,
}

impl Renderer for GuideView<'_> {
	/// Assembles a document body with escaped copy and a fixed navigation link.
	fn render<'a>(&'a self, _: &'a RenderRequest) -> RenderFuture<'a> {
		Box::pin(async move {
			let mut html = format!("<main><h1>{}</h1>", escape_html_text(self.title));
			if let Some(description) = self.description {
				html.push_str(&format!("<p>{}</p>", escape_html_text(description)));
			}
			if !self.steps.is_empty() {
				html.push_str("<ol>");
				for step in self.steps {
					html.push_str(&format!("<li>{}</li>", escape_html_text(step)));
				}
				html.push_str("</ol>");
			}
			html.push_str(&format!(
				r#"<a href="{}">{}</a></main>"#,
				self.link,
				escape_html_text(self.link_text)
			));
			Ok(RenderedApp::new(html, BUILD))
		})
	}

	/// Selects the base style and adds article CSS when the document includes steps.
	fn render_with_modules<'a>(&'a self, request: &'a RenderRequest) -> RenderModulesFuture<'a> {
		Box::pin(async move {
			let page = self.render(request).await?;
			let mut modules = vec![GUIDE_STYLE.into()];
			if !self.steps.is_empty() {
				modules.push(ARTICLE_STYLE.into());
			}
			Ok((page, modules))
		})
	}
}

/// Installs the guide and its own HTML fallback without taking over other routes.
pub(super) fn mount(router: &mut Router, origin: &url::Url) -> DemoResult {
	let guide = Arc::new(GuideRuntime {
		template: DocumentTemplate::server_only(DOCUMENT, BUILD)?,
		copy: serde_json::from_str(include_str!("../assets/notes/guide.json"))?,
		assets: serde_json::from_str(include_str!("../assets/notes/guide-assets.json"))?,
		origin: origin.origin().ascii_serialization(),
	});
	for method in [Method::Get, Method::Head] {
		for path in [GUIDE, "/guide/*path"] {
			let guide = Arc::clone(&guide);
			router.route(method, path, move |request, app| {
				let guide = Arc::clone(&guide);
				async move { Ok(serve(request, &app, &guide).await) }
			})?;
		}
		let guide = Arc::clone(&guide);
		router.route(method, ASSETS, move |request, _| {
			let guide = Arc::clone(&guide);
			async move { Ok(serve_asset(&request, &guide.assets)) }
		})?;
	}
	Ok(())
}

/// Chooses the public HTML status, content, and cache policy for the request path.
async fn serve(request: Request, app: &App, guide: &GuideRuntime) -> Response {
	let copy = &guide.copy;
	let path = request.path.strip_suffix('/').unwrap_or(&request.path);
	let (view, head, status, cache_policy) = if matches!(path, GUIDE | ASSISTANT) {
		let article = path == ASSISTANT;
		let page = if article {
			&copy.assistant
		} else {
			&copy.index
		};
		let (link, link_text) = if article {
			("/notes/assistant.html", "Open Notes assistant")
		} else {
			(ASSISTANT, copy.assistant.title.as_str())
		};
		(
			GuideView {
				title: &page.title,
				description: Some(&page.description),
				steps: &page.steps,
				link,
				link_text,
			},
			public_head(page, &format!("{}{path}", guide.origin), article),
			200,
			CachePolicy::PublicStaleWhileRevalidate {
				seconds: 300,
				stale_seconds: 3600,
			},
		)
	} else {
		(
			GuideView {
				title: &copy.missing_title,
				description: None,
				steps: &[],
				link: GUIDE,
				link_text: "Browse the Notes guide",
			},
			DocumentHead {
				title: copy.missing_title.clone(),
				meta: vec![meta("name", "robots", NOINDEX)],
				..Default::default()
			},
			404,
			CachePolicy::NoStore,
		)
	};
	let result = guide
		.template
		.render_with_manifest(
			&view,
			RenderRequest::new(request.path, Value::Null, BUILD),
			PageOptions {
				status,
				cache_policy,
				..Default::default()
			},
			&head,
			&guide.assets.manifest,
			ViteSsrManifestOptions {
				preload_javascript: false,
			},
		)
		.await;
	if let Some(error) = result.error {
		record_http_error(app, error);
	}
	let mut response = result.response;
	if response.status == 404 {
		response
			.headers
			.insert("x-robots-tag".into(), NOINDEX.into());
	}
	response
		.headers
		.insert("referrer-policy".into(), "no-referrer".into());
	response
		.headers
		.insert("x-content-type-options".into(), "nosniff".into());
	response.headers.insert(
		"content-security-policy".into(),
		"default-src 'none'; style-src 'self'; base-uri 'none'; frame-ancestors 'none'".into(),
	);
	response_for_method(response, request.method)
}

/// Serves the requested CSS bytes from the same build as the manifest.
fn serve_asset(request: &Request, assets: &GuideAssets) -> Response {
	let mut response = match assets.files.get(&request.path) {
		Some(css) => {
			let mut response = Response::text(200, css.clone());
			response
				.headers
				.insert("content-type".into(), "text/css; charset=utf-8".into());
			response.headers.insert(
				"cache-control".into(),
				"public, max-age=31536000, immutable".into(),
			);
			response
		}
		None => {
			let mut response = Response::text(404, "Guide asset not found");
			response
				.headers
				.insert("cache-control".into(), "no-store".into());
			response
		}
	};
	response
		.headers
		.insert("x-content-type-options".into(), "nosniff".into());
	response_for_method(response, request.method)
}

/// Retains the selected representation's headers for HEAD and omits its body.
fn response_for_method(mut response: Response, method: Method) -> Response {
	if method == Method::Head {
		response
			.headers
			.insert("content-length".into(), response.body.len().to_string());
		response.body.clear();
	}
	response
}

/// Populates canonical, social and structured metadata for one authored page.
fn public_head(page: &ArticleCopy, canonical: &str, article: bool) -> DocumentHead {
	let mut head = DocumentHead {
		title: page.title.clone(),
		meta: vec![
			meta("name", "description", &page.description),
			meta("property", "og:title", &page.title),
			meta("property", "og:description", &page.description),
			meta(
				"property",
				"og:type",
				if article { "article" } else { "website" },
			),
			meta("property", "og:url", canonical),
		],
		link: vec![HeadAttributes::from([
			("rel".into(), "canonical".into()),
			("href".into(), canonical.into()),
		])],
		..Default::default()
	};
	if article {
		head.script.push(HeadScript {
			attributes: HeadAttributes::from([("type".into(), "application/ld+json".into())]),
			content: json!({
				"@context": "https://schema.org", "@type": "Article", "headline": page.title,
				"description": page.description, "mainEntityOfPage": canonical,
			})
			.to_string(),
		});
	}
	head
}

/// Creates an ordinary named or social meta element.
fn meta(attribute: &str, name: &str, content: &str) -> HeadAttributes {
	HeadAttributes::from([
		(attribute.into(), name.into()),
		("content".into(), content.into()),
	])
}
