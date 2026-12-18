//! Actual bounded image processing rather than mocked framework behavior.
use super::*;

/// A complete decode removes trailing input bytes and never enlarges an original.
#[test]
fn native_image_processing_reconstructs_bounded_variants() {
	let source = image::DynamicImage::new_rgba8(8, 4);
	let mut encoded = std::io::Cursor::new(Vec::new());
	source
		.write_to(&mut encoded, image::ImageFormat::Png)
		.unwrap();
	let mut bytes = encoded.into_inner();
	bytes.extend_from_slice(b"untrusted trailing payload");
	let output = RustImageProcessor.process(bytes, Some(80)).unwrap();
	let image = image::load_from_memory(&output).unwrap();
	assert_eq!((image.width(), image.height()), (8, 4));
	assert!(!output.windows(10).any(|bytes| bytes == b"untrusted "));
	let source = image::DynamicImage::new_rgb8(8, 4);
	let mut encoded = std::io::Cursor::new(Vec::new());
	source
		.write_to(&mut encoded, image::ImageFormat::Png)
		.unwrap();
	let output = RustImageProcessor
		.process(encoded.into_inner(), Some(4))
		.unwrap();
	let image = image::load_from_memory(&output).unwrap();
	assert_eq!((image.width(), image.height()), (4, 2));
	assert!(RustImageProcessor
		.process(b"\x89PNG\r\n\x1a\ninvalid".to_vec(), Some(8))
		.is_err());
}

/// Canonical reconstruction retains every animation frame while dropping trailing input bytes.
#[test]
fn gif_reconstruction_preserves_all_frames() {
	use image::AnimationDecoder;
	let mut source = Vec::new();
	{
		let mut encoder = image::codecs::gif::GifEncoder::new(&mut source);
		encoder
			.encode_frames(vec![
				image::Frame::new(image::RgbaImage::new(4, 4)),
				image::Frame::new(image::RgbaImage::new(4, 4)),
			])
			.unwrap();
	}
	source.extend_from_slice(b"untrusted trailing payload");
	let output = RustImageProcessor.reconstruct(source, "image/gif").unwrap();
	let decoder = image::codecs::gif::GifDecoder::new(std::io::Cursor::new(output)).unwrap();
	assert_eq!(decoder.into_frames().count(), 2);
	assert!(RustImageProcessor
		.reconstruct(b"GIF89anot an image".to_vec(), "image/gif")
		.is_err());
}
