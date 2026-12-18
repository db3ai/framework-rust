//! Input boundary contracts for durable inbox content.

use super::*;

/// Rejects ambiguous scopes and executable actions before querying any account or inbox.
#[test]
fn public_contract_shapes_preserve_explicit_scope_and_safe_display_metadata() {
	let scope = Scope::account();
	assert_eq!(
		serde_json::to_value(scope).unwrap(),
		serde_json::json!({"type":"account"})
	);
	assert!(serde_json::from_value::<Scope>(
		serde_json::json!({"type":"account","unexpected":true})
	)
	.is_err());
	let message: InAppMessage =
		serde_json::from_value(serde_json::json!({"title":"Ready","body":"Ready"})).unwrap();
	assert_eq!(message.presentation, Presentation::Toast);
	assert_eq!(message.severity, Severity::Info);
}
