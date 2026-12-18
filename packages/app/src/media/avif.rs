//! Bounded AVIF still-image decoding and canonical encoding.

use super::{images::MAX_IMAGE_PIXELS, MediaError};
use image::{DynamicImage, RgbaImage};
use rusty_av1d::{dav1d_parse_sequence_header, include::dav1d::headers::Dav1dSequenceHeader};
use soundkit_avif::{EncodeOptions, PixelBuffer, Subsample};
use soundkit_heif::isobmff::{parse_image_grid, HeifContainer};
use std::{mem::MaybeUninit, ptr::NonNull};

const MAX_BYTES: usize = 32 * 1024 * 1024;

/// Validates container and AV1 dimensions before decoding an upright still.
pub(super) fn decode(source: &[u8]) -> Result<DynamicImage, MediaError> {
	preflight(source)?;
	let decoded = soundkit_avif::decode_avif(source, Some(8)).map_err(|_| MediaError::Image)?;
	check_dimensions(decoded.width, decoded.height)?;
	let PixelBuffer::U8(pixels) = decoded.pixels else {
		return Err(MediaError::Image);
	};
	RgbaImage::from_raw(decoded.width, decoded.height, pixels)
		.map(DynamicImage::ImageRgba8)
		.ok_or(MediaError::Image)
}

/// Re-encodes AVIF with orientation applied and no embedded source metadata.
pub(super) fn reconstruct(source: &[u8]) -> Result<Vec<u8>, MediaError> {
	let pixels = decode(source)?.into_rgba8();
	let preserve_alpha = pixels.as_raw().chunks_exact(4).any(|pixel| pixel[3] != 255);
	let options = EncodeOptions {
		width: pixels.width() as usize,
		height: pixels.height() as usize,
		bit_depth: 8,
		subsample: Subsample::Cs420,
		quantizer: soundkit_avif::quality_to_rav1e_quantizer(65.),
		alpha_quantizer: 0,
		speed: 8,
		encode_alpha: preserve_alpha,
		color_primaries: 1,
		transfer: 13,
		matrix: 6,
	};
	let output =
		soundkit_avif::encode_avif_u8(pixels.as_raw(), options).map_err(|_| MediaError::Image)?;
	if output.len() > MAX_BYTES {
		return Err(MediaError::Image);
	}
	Ok(output)
}

/// Bounds reachable item payloads, grid depth, total sample pixels and encoded sequence dimensions.
fn preflight(source: &[u8]) -> Result<(), MediaError> {
	let container = HeifContainer::parse(source).map_err(|_| MediaError::Image)?;
	if !container
		.brands
		.iter()
		.any(|brand| matches!(brand, b"avif" | b"avis"))
	{
		return Err(MediaError::Image);
	}
	let primary = container.primary_item_id;
	let mut pending = vec![(primary, 0)];
	if let Some(alpha) = container.find_alpha_aux(primary) {
		pending.push((alpha, 0));
	}
	let mut samples = 0_u64;
	let mut bytes = 0_u64;
	let mut visits = 0;
	while let Some((item, depth)) = pending.pop() {
		visits += 1;
		if depth > 8 || visits + pending.len() > 1000 {
			return Err(MediaError::Image);
		}
		let location = container.locations.get(&item).ok_or(MediaError::Image)?;
		bytes = location
			.extents
			.iter()
			.try_fold(bytes, |sum, extent| sum.checked_add(extent.length))
			.ok_or(MediaError::Image)?;
		if bytes > MAX_BYTES as u64 {
			return Err(MediaError::Image);
		}
		let payload = container.item_data(item).map_err(|_| MediaError::Image)?;
		if let Some((width, height)) = container.item_ispe(item) {
			check_dimensions(width, height)?;
		}
		match &container
			.items
			.get(&item)
			.ok_or(MediaError::Image)?
			.item_type
		{
			b"av01" => {
				let (width, height) = sequence_dimensions(&payload)?;
				samples += check_dimensions(width, height)?;
				if samples > 2 * MAX_IMAGE_PIXELS {
					return Err(MediaError::Image);
				}
			}
			b"grid" => {
				let grid = parse_image_grid(&payload).map_err(|_| MediaError::Image)?;
				check_dimensions(grid.output_width, grid.output_height)?;
				let tiles = container.dimg_sources(item);
				if tiles.len() > 1000 - visits - pending.len() {
					return Err(MediaError::Image);
				}
				pending.extend(tiles.into_iter().map(|tile| (tile, depth + 1)));
			}
			_ => return Err(MediaError::Image),
		}
	}
	Ok(())
}

/// Checks decoded dimensions before the decoder can allocate a pixel buffer.
fn check_dimensions(width: u32, height: u32) -> Result<u64, MediaError> {
	let pixels = u64::from(width) * u64::from(height);
	if pixels == 0 || pixels > MAX_IMAGE_PIXELS {
		return Err(MediaError::Image);
	}
	Ok(pixels)
}

/// Reads the sequence header independently of container-provided dimensions.
fn sequence_dimensions(bytes: &[u8]) -> Result<(u32, u32), MediaError> {
	let mut header = MaybeUninit::<Dav1dSequenceHeader>::uninit();
	// The parser reads the supplied slice for this call only and writes the header on success.
	let status = unsafe {
		dav1d_parse_sequence_header(
			NonNull::new(header.as_mut_ptr()),
			Some(NonNull::from(bytes).cast()),
			bytes.len(),
		)
	};
	if status.0 != 0 {
		return Err(MediaError::Image);
	}
	// A successful parse initialized the output above.
	let header = unsafe { header.assume_init() };
	let width = u32::try_from(header.max_width).map_err(|_| MediaError::Image)?;
	let height = u32::try_from(header.max_height).map_err(|_| MediaError::Image)?;
	Ok((width, height))
}
