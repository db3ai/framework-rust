//! Notification retry identities preserve unambiguous recipient/business occurrence ownership.

use super::*;

/// Distinguishes delimiter-containing values and keeps generated provider keys inside mail limits.
#[test]
fn retry_keys_are_stable_and_unambiguous() {
	assert_eq!(
		mail_delivery_key("report.ready", "one", "user"),
		mail_delivery_key("report.ready", "one", "user")
	);
	assert_ne!(
		mail_delivery_key("a/b", "c", "user"),
		mail_delivery_key("a", "b/c", "user")
	);
	assert_ne!(
		mail_delivery_key("report.ready", "one", "user"),
		mail_delivery_key("report.ready", "one", "other")
	);
	assert_eq!(mail_delivery_key("report.ready", "one", "user").len(), 77);
}
