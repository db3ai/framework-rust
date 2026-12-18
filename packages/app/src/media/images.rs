//! Bounded native Rust image decoding and metadata-free WebP variants.

use super::MediaError;
#[cfg(feature = "image-processing")]
use image::{AnimationDecoder, ImageDecoder, ImageReader};
#[cfg(feature = "image-processing")]
use std::io::Cursor;

#[cfg(feature = "image-processing")]
pub(super) const MAX_IMAGE_PIXELS: u64 = 40_000_000;

#[cfg(feature = "image-processing")]
const MAX_IMAGE_BYTES: usize = 32 * 1024 * 1024;

/// Replaceable synchronous CPU engine called only inside the manager's bounded blocking lane.
pub trait ImageProcessor: Send + Sync {
	/// Fully decodes an image and returns canonical WebP bytes without enlarging the source.
	fn process(&self, source: Vec<u8>, width: Option<u32>) -> Result<Vec<u8>, MediaError>;
	/// Fully reconstructs an allowlisted source without preserving trailing or metadata bytes.
	fn reconstruct(&self, _source: Vec<u8>, _mime_type: &str) -> Result<Vec<u8>, MediaError> {
		Err(MediaError::Image)
	}
}
/// Rust image decoder/encoder with explicit decoded-pixel and allocation bounds.
#[cfg(feature = "image-processing")]
pub struct RustImageProcessor;
#[cfg(feature = "image-processing")]
impl ImageProcessor for RustImageProcessor {
	/// Re-encodes the full raster and preserves all frames for GIF and WebP.
	fn reconstruct(&self, source: Vec<u8>, mime_type: &str) -> Result<Vec<u8>, MediaError> {
		#[cfg(feature = "image-avif")]
		if mime_type == "image/avif" {
			return super::avif::reconstruct(&source);
		}
		let format = match mime_type {
			"image/jpeg" => image::ImageFormat::Jpeg,
			"image/png" => image::ImageFormat::Png,
			"image/gif" => image::ImageFormat::Gif,
			"image/webp" => image::ImageFormat::WebP,
			_ => return Err(MediaError::Image),
		};
		if format == image::ImageFormat::Gif {
			let mut decoder = image::codecs::gif::GifDecoder::new(Cursor::new(source))
				.map_err(|_| MediaError::Image)?;
			let mut limits = image::Limits::default();
			limits.max_alloc = Some(200 * 1024 * 1024);
			decoder.set_limits(limits).map_err(|_| MediaError::Image)?;
			let mut frames = Vec::new();
			let mut pixels = 0_u64;
			for frame in decoder.into_frames() {
				let frame = frame.map_err(|_| MediaError::Image)?;
				pixels = pixels
					.checked_add(
						u64::from(frame.buffer().width()) * u64::from(frame.buffer().height()),
					)
					.ok_or(MediaError::Image)?;
				if pixels > MAX_IMAGE_PIXELS || frames.len() >= 1000 {
					return Err(MediaError::Image);
				}
				frames.push(frame);
			}
			let mut output = Vec::new();
			image::codecs::gif::GifEncoder::new(&mut output)
				.encode_frames(frames)
				.map_err(|_| MediaError::Image)?;
			return Ok(output);
		}
		if format == image::ImageFormat::WebP {
			if let Some(animation) = super::animated_webp::open_animation(&source)? {
				return super::animated_webp::reconstruct(animation);
			}
		}
		let mut reader = ImageReader::with_format(Cursor::new(source), format);
		let mut limits = image::Limits::default();
		limits.max_alloc = Some(200 * 1024 * 1024);
		reader.limits(limits);
		let mut decoder = reader.into_decoder().map_err(|_| MediaError::Image)?;
		let dimensions = decoder.dimensions();
		if u64::from(dimensions.0) * u64::from(dimensions.1) > MAX_IMAGE_PIXELS {
			return Err(MediaError::Image);
		}
		let orientation = decoder.orientation().map_err(|_| MediaError::Image)?;
		let mut image =
			image::DynamicImage::from_decoder(decoder).map_err(|_| MediaError::Image)?;
		image.apply_orientation(orientation);
		if format == image::ImageFormat::WebP {
			return encode_webp(image, 90.);
		}
		let mut output = Cursor::new(Vec::new());
		if format == image::ImageFormat::Jpeg {
			image::codecs::jpeg::JpegEncoder::new_with_quality(&mut output, 90)
				.encode_image(&image)
				.map_err(|_| MediaError::Image)?;
		} else {
			image
				.write_to(&mut output, format)
				.map_err(|_| MediaError::Image)?;
		}
		let output = output.into_inner();
		if output.len() > MAX_IMAGE_BYTES {
			return Err(MediaError::Image);
		}
		Ok(output)
	}

	/// Applies EXIF orientation and bounded resizing before metadata-free WebP encoding.
	fn process(&self, source: Vec<u8>, width: Option<u32>) -> Result<Vec<u8>, MediaError> {
		let mut decoded = decode_preview(&source, true)?;
		if let Some(width) = width {
			if width == 0 || width > 4096 {
				return Err(MediaError::Invalid);
			}
			if width < decoded.width() {
				let source_width = u64::from(decoded.width());
				let height = ((u64::from(decoded.height()) * u64::from(width) + source_width / 2)
					/ source_width)
					.max(1) as u32;
				decoded =
					decoded.resize_exact(width, height, image::imageops::FilterType::Lanczos3);
			}
		}
		encode_webp(decoded, 82.)
	}
}

/// Fits a first-frame preview within a square, preserving the source orientation.
#[cfg(feature = "image-processing")]
pub(crate) fn fit_webp(source: &[u8], side: u32) -> Result<(Vec<u8>, u32, u32), MediaError> {
	let mut decoded = decode_preview(source, false)?;
	let longest = decoded.width().max(decoded.height());
	if longest > side {
		let dimension = |value: u32| {
			((u64::from(value) * u64::from(side) + u64::from(longest / 2)) / u64::from(longest))
				.max(1) as u32
		};
		decoded = decoded.resize_exact(
			dimension(decoded.width()),
			dimension(decoded.height()),
			image::imageops::FilterType::Lanczos3,
		);
	}
	let (width, height) = (decoded.width(), decoded.height());
	Ok((encode_webp(decoded, 82.)?, width, height))
}

/// Decodes a bounded first frame and applies EXIF orientation when requested.
#[cfg(feature = "image-processing")]
fn decode_preview(source: &[u8], upright: bool) -> Result<image::DynamicImage, MediaError> {
	#[cfg(feature = "image-avif")]
	if image::guess_format(source).ok() == Some(image::ImageFormat::Avif) {
		return super::avif::decode(source);
	}
	if upright && source.get(8..12) == Some(b"WEBP") {
		if let Some(mut animation) = super::animated_webp::open_animation(source)? {
			return animation.frame().map(|(frame, _)| frame);
		}
	}
	let mut reader = ImageReader::new(Cursor::new(source))
		.with_guessed_format()
		.map_err(|_| MediaError::Image)?;
	let mut limits = image::Limits::default();
	limits.max_alloc = Some(200 * 1024 * 1024);
	reader.limits(limits);
	let mut decoder = reader.into_decoder().map_err(|_| MediaError::Image)?;
	let (width, height) = decoder.dimensions();
	if u64::from(width) * u64::from(height) > MAX_IMAGE_PIXELS {
		return Err(MediaError::Image);
	}
	let orientation = upright
		.then(|| decoder.orientation())
		.transpose()
		.map_err(|_| MediaError::Image)?;
	let mut pixels = image::DynamicImage::from_decoder(decoder).map_err(|_| MediaError::Image)?;
	if let Some(orientation) = orientation {
		pixels.apply_orientation(orientation);
	}
	Ok(pixels)
}

/// Encodes a complete frame without EXIF, XMP or source color profile chunks.
#[cfg(feature = "image-processing")]
pub(super) fn encode_webp(
	decoded: image::DynamicImage,
	quality: f32,
) -> Result<Vec<u8>, MediaError> {
	let pixels = decoded.into_rgba8();
	let image = webp_rust::ImageBuffer {
		width: pixels.width() as usize,
		height: pixels.height() as usize,
		rgba: pixels.into_raw(),
	};
	let settings = webp_rust::LossyEncodingConfig {
		quality,
		method: 2,
		..Default::default()
	};
	let output = webp_rust::encode_lossy_with_config(&image, &settings, None)
		.map_err(|_| MediaError::Image)?;
	if output.len() > MAX_IMAGE_BYTES {
		return Err(MediaError::Image);
	}
	Ok(output)
}
