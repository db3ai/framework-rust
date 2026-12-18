use super::nonempty;

/// Rejects blank configuration values while preserving meaningful text.
#[test]
fn trims_and_rejects_blank_values() {
	assert_eq!(nonempty("  db3  "), Some("db3"));
	assert_eq!(nonempty(" \t "), None);
}
