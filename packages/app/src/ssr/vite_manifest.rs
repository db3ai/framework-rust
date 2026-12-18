//! Request-local asset links sourced from the production client manifest.

use std::collections::{BTreeMap, HashSet};

use super::{DocumentHead, HeadAttributes};

/// Vite's production mapping from rendered module IDs to public asset files.
pub type ViteSsrManifest = BTreeMap<String, Vec<String>>;

/// Per-page asset preload policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ViteSsrManifestOptions {
	/// Adds modulepreload links for JavaScript files when enabled.
	pub preload_javascript: bool,
}

impl Default for ViteSsrManifestOptions {
	/// Enables JavaScript preloading for hydrating pages.
	fn default() -> Self {
		Self {
			preload_javascript: true,
		}
	}
}

/// Appends assets for the rendered modules, preserving order and existing head links.
/// Load the manifest from the same trusted release as the client assets.
pub fn apply_vite_ssr_manifest<'a>(
	head: &mut DocumentHead,
	manifest: &ViteSsrManifest,
	modules: impl IntoIterator<Item = &'a str>,
	options: ViteSsrManifestOptions,
) {
	let mut seen: HashSet<String> = head
		.link
		.iter()
		.filter_map(|link| link.get("href")?.as_str().map(str::to_owned))
		.collect();
	for module in modules {
		for file in manifest.get(module).into_iter().flatten() {
			let file = file.trim();
			if file.is_empty() {
				continue;
			}
			let href = if file.starts_with('/') {
				file.to_owned()
			} else {
				format!("/{file}")
			};
			if seen.contains(&href) {
				continue;
			}
			if let Some(link) = asset_link(&href, options) {
				seen.insert(href);
				head.link.push(link);
			}
		}
	}
}

/// Selects the stylesheet or preload attributes for an emitted client file.
fn asset_link(href: &str, options: ViteSsrManifestOptions) -> Option<HeadAttributes> {
	let (_, extension) = href.rsplit_once('.')?;
	let mut link = HeadAttributes::from([("href".into(), href.into())]);
	let rel = match extension {
		"css" => "stylesheet",
		"js" if options.preload_javascript => {
			link.insert("crossorigin".into(), true.into());
			"modulepreload"
		}
		"woff" | "woff2" => {
			link.insert("as".into(), "font".into());
			link.insert("type".into(), format!("font/{extension}").into());
			link.insert("crossorigin".into(), true.into());
			"preload"
		}
		"avif" | "gif" | "jpeg" | "jpg" | "png" | "webp" => {
			link.insert("as".into(), "image".into());
			"preload"
		}
		_ => return None,
	};
	link.insert("rel".into(), rel.into());
	Some(link)
}
