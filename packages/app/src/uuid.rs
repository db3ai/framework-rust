//! Shared format and random generation for textual UUIDs.

/// Recognizes the textual UUID versions and variants supported by framework models and validators.
pub(crate) fn valid_text(value: &str) -> bool {
	let bytes = value.as_bytes();
	bytes.len() == 36
		&& bytes.iter().enumerate().all(|(index, byte)| {
			if matches!(index, 8 | 13 | 18 | 23) {
				*byte == b'-'
			} else {
				byte.is_ascii_hexdigit()
			}
		}) && matches!(bytes[14], b'1'..=b'5')
		&& matches!(bytes[19], b'8' | b'9' | b'a' | b'A' | b'b' | b'B')
}

/// Returns a lowercase version 4 UUID from the application's existing random source.
pub(crate) fn new_v4() -> String {
	let mut bytes: [u8; 16] = rand::random();
	bytes[6] = bytes[6] & 0x0f | 0x40;
	bytes[8] = bytes[8] & 0x3f | 0x80;
	let raw = hex::encode(bytes);
	format!(
		"{}-{}-{}-{}-{}",
		&raw[..8],
		&raw[8..12],
		&raw[12..16],
		&raw[16..20],
		&raw[20..]
	)
}
