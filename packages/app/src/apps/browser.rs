//! Immutable browser assets linked into admitted feature apps.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::path::validate_relative_path;
use super::{AppError, AppPath, ClientEntry, NavigationItem};

/// Declares the prebuilt, package-relative assets of one feature.
#[derive(Clone, Deserialize)]
pub struct BrowserClientDeclaration {
	/// Browser entry as a JavaScript ES module.
	pub entry: String,
	/// Stylesheets in load order.
	#[serde(default)]
	pub styles: Vec<String>,
	/// Additional module chunks and assets that may be imported by the entry and CSS.
	#[serde(default)]
	pub files: Vec<String>,
	/// Links to relative views in the mounted client.
	#[serde(default)]
	pub navigation: Vec<NavigationItem>,
}

impl BrowserClientDeclaration {
	/// Validates the client and returns its exact file allowlist.
	pub fn asset_types(&self) -> Result<BTreeMap<String, &'static str>, AppError> {
		ClientEntry {
			entry: self.entry.clone(),
			navigation: self.navigation.clone(),
		}
		.validate()?;
		if !asset_path(&self.entry)
			|| content_type(&self.entry) != Some("text/javascript; charset=utf-8")
		{
			return Err(AppError::new(
				"feature client entry requires a package-relative JavaScript module",
			));
		}
		if self
			.navigation
			.iter()
			.any(|link| !link.path.is_empty() && !asset_path(&link.path))
		{
			return Err(AppError::new(
				"feature navigation requires an app-relative path",
			));
		}
		let mut files = BTreeMap::from([(self.entry.clone(), "text/javascript; charset=utf-8")]);
		for file in &self.styles {
			if content_type(file) != Some("text/css; charset=utf-8") {
				return Err(AppError::new(format!(
					"feature stylesheet {file:?} must be a CSS file"
				)));
			}
			add_asset(&mut files, file)?;
		}
		for file in &self.files {
			add_asset(&mut files, file)?;
		}
		Ok(files)
	}
}

/// Records a supported, unambiguous file name in the generated allowlist.
fn add_asset(files: &mut BTreeMap<String, &'static str>, file: &str) -> Result<(), AppError> {
	let error = || {
		AppError::new(format!(
			"invalid, unsupported or duplicate feature browser file {file:?}"
		))
	};
	let kind = content_type(file).ok_or_else(error)?;
	if !asset_path(file) || files.insert(file.into(), kind).is_some() {
		return Err(error());
	}
	Ok(())
}

/// Accepts only paths safe in both the package and the host route.
fn asset_path(path: &str) -> bool {
	validate_relative_path(path, false).is_ok()
		&& !path.split('/').any(|segment| segment.starts_with('.'))
}

/// Maps the portable feature asset types independently of platform MIME settings.
fn content_type(file: &str) -> Option<&'static str> {
	match Path::new(file)
		.extension()?
		.to_str()?
		.to_ascii_lowercase()
		.as_str()
	{
		"js" | "mjs" => Some("text/javascript; charset=utf-8"),
		"css" => Some("text/css; charset=utf-8"),
		"json" | "map" => Some("application/json"),
		"svg" => Some("image/svg+xml"),
		"png" => Some("image/png"),
		"jpg" | "jpeg" => Some("image/jpeg"),
		"gif" => Some("image/gif"),
		"webp" => Some("image/webp"),
		"avif" => Some("image/avif"),
		"woff" => Some("font/woff"),
		"woff2" => Some("font/woff2"),
		"wasm" => Some("application/wasm"),
		_ => None,
	}
}

/// Owns validated build output without a runtime dependency on package files.
#[derive(Clone)]
pub struct BrowserClientBundle {
	entry: ClientEntry,
	styles: Vec<String>,
	digest: String,
	assets: Vec<BrowserAsset>,
}

/// One exact asset route and the bytes compiled into its feature.
#[derive(Clone)]
pub struct BrowserAsset {
	/// Relative asset path before publishing, or its exact host route after publishing.
	pub path: String,
	/// Portable HTTP content type.
	pub content_type: &'static str,
	/// Static resource bytes included by the build.
	pub body: &'static [u8],
}

/// Public client metadata with its internal route table available to the host.
#[derive(Serialize)]
pub struct PublishedClient {
	/// Absolute app identity relative to the host.
	pub id: String,
	/// The feature's display name.
	pub name: String,
	/// The compiled release that supplied the files.
	pub version: String,
	/// Same-origin JavaScript entry route.
	pub entry: String,
	/// Same-origin stylesheet routes in load order.
	pub styles: Vec<String>,
	/// Named views relative to the feature root.
	pub navigation: Vec<NavigationItem>,
	/// Exact asset routes for the host to mount behind viewer authorization.
	#[serde(skip)]
	pub assets: Vec<BrowserAsset>,
}

impl BrowserClientBundle {
	/// Validates the linked resources and fingerprints their ordered paths and bytes.
	pub fn new(
		declaration: BrowserClientDeclaration,
		contents: BTreeMap<String, &'static [u8]>,
	) -> Result<Self, AppError> {
		let types = declaration.asset_types()?;
		if contents.len() != types.len() {
			return Err(AppError::new(
				"feature browser files differ from their declaration",
			));
		}
		let mut hash = Sha256::new();
		let mut assets = Vec::with_capacity(types.len());
		for (name, content_type) in types {
			let body = *contents.get(&name).ok_or_else(|| {
				AppError::new(format!("feature browser file {name:?} is missing"))
			})?;
			for value in [name.as_bytes(), body] {
				hash.update((value.len() as u64).to_be_bytes());
				hash.update(value);
			}
			assets.push(BrowserAsset {
				path: name,
				content_type,
				body,
			});
		}
		Ok(Self {
			entry: ClientEntry {
				entry: declaration.entry,
				navigation: declaration.navigation,
			},
			styles: declaration.styles,
			digest: format!("{:x}", hash.finalize()),
			assets,
		})
	}

	/// Keeps the existing detached app description consistent with the linked bundle.
	pub(crate) fn entry(&self) -> &ClientEntry {
		&self.entry
	}

	/// Binds linked resources to the exact admitted app path and compiled release.
	pub(crate) fn publish(&self, root: &str, path: &AppPath, name: &str, version: &str) -> PublishedClient {
		let prefix = format!("{root}{path}/{version}/{}/", self.digest);
		PublishedClient {
			id: path.to_string(),
			name: name.into(),
			version: version.into(),
			entry: format!("{prefix}{}", self.entry.entry),
			styles: self
				.styles
				.iter()
				.map(|path| format!("{prefix}{path}"))
				.collect(),
			navigation: self.entry.navigation.clone(),
			assets: self
				.assets
				.iter()
				.map(|asset| BrowserAsset {
					path: format!("{prefix}{}", asset.path),
					content_type: asset.content_type,
					body: asset.body,
				})
				.collect(),
		}
	}
}
