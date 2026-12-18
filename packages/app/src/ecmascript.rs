//! ECMAScript semantics shared by framework services.

/// Ranks canonical array indices before ordinary properties in a stable sort.
pub(crate) fn property_index(key: &str) -> u32 {
	key.parse::<u32>()
		.ok()
		.filter(|index| index.to_string() == key)
		.unwrap_or(u32::MAX)
}
