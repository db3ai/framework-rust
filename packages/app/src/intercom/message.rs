//! Plain-text content and action links for a direct Messenger message.

use serde::{Deserialize, Serialize};
use url::Url;

use crate::config::trim_ecmascript;
use crate::ssr::escape_html_text;

use super::Error;

/// Plain-text content for a direct Messenger message.
#[derive(Deserialize, Serialize)]
pub struct Message {
	/// The heading displayed above the body.
	pub title: String,
	/// Message text whose line breaks are retained.
	pub body: String,
	/// An optional browser action with a visible label.
	pub action: Option<Action>,
}

/// A named action that opens an absolute HTTP or HTTPS destination.
#[derive(Deserialize, Serialize)]
pub struct Action {
	/// The visible action label.
	pub label: String,
	/// The absolute browser location.
	pub href: String,
}

/// Escapes plain text and normalizes the optional action link before rendering its HTML.
pub(super) fn render(message: &Message) -> Result<String, Error> {
	if trim_ecmascript(&message.title).is_empty() || trim_ecmascript(&message.body).is_empty() {
		return Err(Error::Invalid(
			"Intercom requires a title and non-empty plain body.",
		));
	}
	let title = escape_html_text(&message.title);
	let body = escape_html_text(&message.body).replace('\n', "<br>");
	let mut result = format!("<p><strong>{title}</strong></p><p>{body}</p>");
	if let Some(action) = &message.action {
		let invalid =
			Error::Invalid("Intercom actions require an HTTP(S) destination and a label.");
		let address = Url::parse(&action.href).map_err(|_| invalid)?;
		if !matches!(address.scheme(), "http" | "https")
			|| !address.username().is_empty()
			|| address.password().is_some()
			|| trim_ecmascript(&action.label).is_empty()
		{
			return Err(Error::Invalid(
				"Intercom actions require an HTTP(S) destination and a label.",
			));
		}
		let href = escape_html_text(address.as_str());
		let label = escape_html_text(&action.label);
		result.push_str(&format!("<p><a href=\"{href}\">{label}</a></p>"));
	}
	Ok(result)
}
