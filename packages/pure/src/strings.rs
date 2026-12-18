//! String helpers without application or runtime dependencies.

/// Returns a trimmed, nonempty value or `None` for whitespace-only input.
///
/// This is useful at configuration boundaries where an empty environment
/// variable should behave like an absent value.
pub fn nonempty(value: &str) -> Option<&str> {
	let trimmed = value.trim();
	(!trimmed.is_empty()).then_some(trimmed)
}

#[cfg(test)]
#[path = "tests/strings.rs"]
mod tests;
