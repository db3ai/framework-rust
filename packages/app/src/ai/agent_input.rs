use std::sync::Arc;

use super::{AiFuture, CallContext, InputItem, UserInputPart};

/// Supplies the admitted user message and the ordered history selected for the provider.
pub struct AgentInputContext<'a> {
	/// The available input from earlier completed turns.
	pub previous_messages: &'a [InputItem],
	/// The original user message, with any managed file references.
	pub message: &'a InputItem,
	/// Whether the provider holds an opaque prefix for the earlier history.
	pub compacted: bool,
}

/// Complete application-built input for one attempt or preview.
pub struct AgentModelInput {
	/// Model messages in provider order.
	pub messages: Vec<InputItem>,
	/// Whether to keep the selected provider's opaque prefix before those messages.
	pub use_compacted_history: bool,
}

/// Assembles authorized provider input after admission or for a transport-free preview.
/// Recovered tools and steering are managed by the run after the builder returns.
pub type AgentInputBuilder = Arc<
	dyn for<'a> Fn(&'a CallContext, AgentInputContext<'a>) -> AiFuture<'a, AgentModelInput>
		+ Send
		+ Sync,
>;

/// Retains readable user text without putting private image bytes in a saved context.
pub(super) fn retained_user_content(parts: &[UserInputPart]) -> String {
	parts.iter().map(|part| match part {
		UserInputPart::Text(text) => text.as_str(),
		UserInputPart::Image(_) => "(Private image from an earlier request.)",
	}).collect::<Vec<_>>().join("\n")
}
