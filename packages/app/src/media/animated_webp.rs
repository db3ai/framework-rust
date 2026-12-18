//! Canonical WebP animation from fresh encoded canvas frames.

use super::{
	images::{encode_webp, MAX_IMAGE_PIXELS},
	MediaError,
};
use image::{metadata::Orientation, DynamicImage, RgbImage, RgbaImage};
use image_webp::{LoopCount, WebPDecoder};
use std::io::Cursor;

const MAX_FRAME_COUNT: u32 = 1000;
const MAX_OUTPUT_BYTES: usize = 32 * 1024 * 1024;

/// Holds a bounded decoder and reuses one canvas allocation.
pub(super) struct Animation<'a> {
	decoder: WebPDecoder<Cursor<&'a [u8]>>,
	canvas: Vec<u8>,
	orientation: Orientation,
	background: [u8; 4],
}

/// Opens an animation only after checking the decoded canvas and total frame budget.
pub(super) fn open_animation(data: &[u8]) -> Result<Option<Animation<'_>>, MediaError> {
	let mut decoder = WebPDecoder::new(Cursor::new(data)).map_err(|_| MediaError::Image)?;
	if !decoder.is_animated() {
		return Ok(None);
	}
	let (width, height) = decoder.dimensions();
	let frames = decoder.num_frames();
	let pixels = u64::from(width) * u64::from(height);
	if frames == 0 || frames > MAX_FRAME_COUNT || pixels > MAX_IMAGE_PIXELS / u64::from(frames) {
		return Err(MediaError::Image);
	}
	decoder.set_memory_limit(MAX_IMAGE_PIXELS as usize * 4);
	let background = decoder.background_color_hint().unwrap_or([0; 4]);
	decoder
		.set_background_color(background)
		.map_err(|_| MediaError::Image)?;
	let orientation = decoder
		.exif_metadata()
		.map_err(|_| MediaError::Image)?
		.as_deref()
		.and_then(Orientation::from_exif_chunk)
		.unwrap_or(Orientation::NoTransforms);
	let canvas = vec![0; decoder.output_buffer_size().ok_or(MediaError::Image)?];
	Ok(Some(Animation {
		decoder,
		canvas,
		orientation,
		background,
	}))
}

impl Animation<'_> {
	/// Returns the next displayed frame and its duration, with source orientation applied.
	pub(super) fn frame(&mut self) -> Result<(DynamicImage, u32), MediaError> {
		let duration = self
			.decoder
			.read_frame(&mut self.canvas)
			.map_err(|_| MediaError::Image)?;
		let (width, height) = self.decoder.dimensions();
		let mut image = if self.decoder.has_alpha() {
			RgbaImage::from_raw(width, height, self.canvas.clone()).map(DynamicImage::ImageRgba8)
		} else {
			RgbImage::from_raw(width, height, self.canvas.clone()).map(DynamicImage::ImageRgb8)
		}
		.ok_or(MediaError::Image)?;
		image.apply_orientation(self.orientation);
		Ok((image, duration))
	}
}

/// Re-encodes every frame without source metadata, keeping timing and repeat behavior.
pub(super) fn reconstruct(mut animation: Animation<'_>) -> Result<Vec<u8>, MediaError> {
	let loops = match animation.decoder.loop_count() {
		LoopCount::Forever => 0,
		LoopCount::Times(count) => count.get(),
	};
	let frames = animation.decoder.num_frames();
	let (first, duration) = animation.frame()?;
	let (width, height) = (first.width(), first.height());
	let mut output = b"RIFF\0\0\0\0WEBP".to_vec();
	let mut canvas = [0; 10];
	canvas[0] = 2;
	put_u24(&mut canvas[4..], width - 1);
	put_u24(&mut canvas[7..], height - 1);
	append_chunk(&mut output, b"VP8X", &canvas)?;
	let [r, g, b, a] = animation.background;
	let [loop0, loop1] = loops.to_le_bytes();
	append_chunk(&mut output, b"ANIM", &[b, g, r, a, loop0, loop1])?;
	append_frame(&mut output, first, duration)?;
	for _ in 1..frames {
		let (pixels, duration) = animation.frame()?;
		append_frame(&mut output, pixels, duration)?;
	}
	let size = (output.len() - 8) as u32;
	output[4..8].copy_from_slice(&size.to_le_bytes());
	Ok(output)
}

/// Encapsulates just the image bitstream and optional alpha from the fresh still frame.
fn append_frame(
	output: &mut Vec<u8>,
	pixels: DynamicImage,
	duration: u32,
) -> Result<(), MediaError> {
	let mut frame = vec![0; 16];
	put_u24(&mut frame[6..], pixels.width() - 1);
	put_u24(&mut frame[9..], pixels.height() - 1);
	put_u24(&mut frame[12..], duration);
	frame[15] = 2; // full displayed canvas replaces the previous frame
	let still = encode_webp(pixels, 90.)?;
	let mut source = still.get(12..).ok_or(MediaError::Image)?;
	while source.len() >= 8 {
		let kind: &[u8; 4] = source[..4].try_into().map_err(|_| MediaError::Image)?;
		let size =
			u32::from_le_bytes(source[4..8].try_into().map_err(|_| MediaError::Image)?) as usize;
		if size > source.len() - 8 {
			return Err(MediaError::Image);
		}
		if kind == b"ALPH" {
			output[20] |= 0x10;
		}
		if matches!(kind, b"VP8 " | b"VP8L" | b"ALPH") {
			append_chunk(&mut frame, kind, &source[8..8 + size])?;
		}
		source = source.get(8 + size + size % 2..).ok_or(MediaError::Image)?;
	}
	if frame.len() == 16 {
		return Err(MediaError::Image);
	}
	append_chunk(output, b"ANMF", &frame)
}

/// Writes one bounded RIFF chunk and its even-byte padding.
fn append_chunk(output: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) -> Result<(), MediaError> {
	if data.len() + 9 > MAX_OUTPUT_BYTES.saturating_sub(output.len()) {
		return Err(MediaError::Image);
	}
	output.extend_from_slice(kind);
	output.extend_from_slice(&(data.len() as u32).to_le_bytes());
	output.extend_from_slice(data);
	if data.len() % 2 != 0 {
		output.push(0);
	}
	Ok(())
}

/// Writes the low three bytes of a bounded WebP coordinate or duration.
fn put_u24(target: &mut [u8], value: u32) {
	target[..3].copy_from_slice(&value.to_le_bytes()[..3]);
}
