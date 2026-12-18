//! Width selection and disposable storage for managed image previews.

use super::{Media, MediaError, MediaLibrary};
use crate::storage::{
	normalize_path, read_bounded, PutOptions, Reader, StorageDisk, StorageError, Visibility,
};
use std::sync::{Arc, Weak};

const MAX_WIDTH: u32 = 4096;
const MAX_SOURCE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_VARIANT_BYTES: u64 = 128 * 1024 * 1024;

/// Selects the disposable disk and directory used for responsive images.
#[derive(Clone)]
pub struct ImageVariantOptions {
	/// Uses the original file's recorded disk when omitted.
	pub cache_disk: Option<String>,
	/// Names a relative directory within the chosen disk.
	pub cache_prefix: String,
}

impl Default for ImageVariantOptions {
	/// Uses the same versioned cache path as earlier source-disk variants.
	fn default() -> Self {
		Self {
			cache_disk: None,
			cache_prefix: "image-cache".into(),
		}
	}
}

/// A scoped image variant with its already opened storage stream.
pub struct ImageVariant {
	pub reader: Reader,
	pub mime_type: String,
	pub path: Option<String>,
	pub cached: bool,
}

/// Parses the first URL width and retains original dimensions when no width is supplied.
pub fn image_variant_width(query: Option<&str>) -> Result<Option<u32>, MediaError> {
	let width = url::form_urlencoded::parse(query.unwrap_or("").as_bytes())
		.find_map(|(key, value)| (key == "w").then_some(value));
	let Some(width) = width else { return Ok(None) };
	if width.is_empty()
		|| width.starts_with('0')
		|| !width.bytes().all(|byte| byte.is_ascii_digit())
	{
		return Err(MediaError::Invalid);
	}
	width
		.parse()
		.ok()
		.filter(|width| *width <= MAX_WIDTH)
		.map(Some)
		.ok_or(MediaError::Invalid)
}

impl Media {
	/// Selects a named cache while retaining each managed file's immutable source location.
	pub fn with_image_variant_cache(
		mut self,
		mut options: ImageVariantOptions,
	) -> Result<Self, MediaError> {
		options.cache_prefix = normalize_path(&options.cache_prefix, false)?;
		if let Some(disk) = &options.cache_disk {
			self.storage.validate_disk(disk)?;
		}
		self.image_options = options;
		Ok(self)
	}

	/// Returns a bounded, buffered image for existing callers of the media service.
	pub async fn render_image(
		&self,
		library: &MediaLibrary,
		id: &str,
		width: Option<u32>,
	) -> Result<(Vec<u8>, String), MediaError> {
		let variant = self.open_image_variant(library, id, width).await?;
		let limit = if variant.path.is_some() {
			MAX_VARIANT_BYTES
		} else {
			MAX_SOURCE_BYTES
		};
		Ok((
			read_bounded(variant.reader, limit).await?,
			variant.mime_type,
		))
	}

	/// Opens an authorized image preview from the cache, or generates it under bounded admission.
	pub async fn open_image_variant(
		&self,
		library: &MediaLibrary,
		id: &str,
		width: Option<u32>,
	) -> Result<ImageVariant, MediaError> {
		if width.is_some_and(|width| !(1..=MAX_WIDTH).contains(&width)) {
			return Err(MediaError::Invalid);
		}
		let file = self.file(library, id).await?;
		let source = self.storage.open_disk(&file.disk).await?;
		let mime_type = file.mime_type.trim().to_ascii_lowercase();
		if matches!(mime_type.as_str(), "image/svg+xml" | "image/gif") {
			let reader = source.read_stored(&file.path).await?;
			return Ok(ImageVariant {
				reader,
				mime_type,
				path: None,
				cached: false,
			});
		}
		if !matches!(
			mime_type.as_str(),
			"image/jpeg" | "image/png" | "image/webp" | "image/avif"
		) {
			return Err(MediaError::Image);
		}
		let cache = self.image_cache_disk(&file.disk).await?;
		let name = width.map_or_else(|| "original.webp".into(), |width| format!("w-{width}.webp"));
		let key = format!("{}/{name}", self.image_cache_folder(id));
		if let Some(reader) = read_cached(&*cache, &key).await? {
			return Ok(cached_image(reader, key, true));
		}
		let processor = self.processor.clone().ok_or(MediaError::Image)?;
		let lock = {
			let mut locks = self.variants.lock().expect("media variant lock");
			locks.retain(|_, entry| entry.strong_count() > 0);
			let identity = format!("{}:{key}", cache.name());
			if let Some(lock) = locks.get(&identity).and_then(Weak::upgrade) {
				lock
			} else {
				let lock = Arc::new(tokio::sync::Mutex::new(()));
				locks.insert(identity, Arc::downgrade(&lock));
				lock
			}
		};
		let _guard = lock.lock().await;
		if let Some(reader) = read_cached(&*cache, &key).await? {
			return Ok(cached_image(reader, key, true));
		}
		let _pending = self.pending.try_acquire().map_err(|_| MediaError::Busy)?;
		let slot = Arc::clone(&self.image_slots)
			.acquire_owned()
			.await
			.map_err(|_| MediaError::Busy)?;
		let source = crate::storage::read_bounded(source.read_stored(&file.path).await?, MAX_SOURCE_BYTES).await?;
		let task = tokio::task::spawn_blocking(move || {
			let _slot = slot;
			processor.process(source, width)
		});
		let bytes = tokio::time::timeout(std::time::Duration::from_secs(20), task)
			.await
			.map_err(|_| MediaError::Timeout)?
			.map_err(|_| MediaError::Image)??;
		self.file(library, id).await?;
		cache
			.put(
				&key,
				bytes,
				PutOptions {
					visibility: Visibility::Private,
					mime_type: Some("image/webp".into()),
				},
			)
			.await?;
		if let Err(error) = self.file(library, id).await {
			cache.delete(&key).await?;
			return Err(error);
		}
		Ok(cached_image(cache.read_stream(&key).await?, key, false))
	}

	/// Resolves a configured derived-object disk independently of the source path.
	pub(super) async fn image_cache_disk(
		&self,
		source_disk: &str,
	) -> Result<Arc<dyn StorageDisk>, MediaError> {
		Ok(self.storage.open_disk(
			self.image_options
				.cache_disk
				.as_deref()
				.unwrap_or(source_disk),
		).await?)
	}

	/// Names only the derived directory of this immutable managed file.
	pub(super) fn image_cache_folder(&self, id: &str) -> String {
		format!("{}/v1/{id}", self.image_options.cache_prefix)
	}
}

/// Only a missing cached object triggers generation. Provider failures remain visible.
async fn read_cached(disk: &dyn StorageDisk, key: &str) -> Result<Option<Reader>, MediaError> {
	match disk.read_stream(key).await {
		Ok(reader) => Ok(Some(reader)),
		Err(StorageError::Missing) => Ok(None),
		Err(error) => Err(error.into()),
	}
}

/// Builds the public response contract without exposing original storage metadata.
fn cached_image(reader: Reader, path: String, cached: bool) -> ImageVariant {
	ImageVariant {
		reader,
		mime_type: "image/webp".into(),
		path: Some(path),
		cached,
	}
}
