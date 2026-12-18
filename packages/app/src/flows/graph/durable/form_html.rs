//! Escaped standalone HTML for the public form trigger.

use std::collections::BTreeMap;
use std::fmt::Write;

use serde_json::Value;

use super::super::GraphDefinition;
use super::form::FormSettings;
use crate::flows::{ValueDefinition, ValueKind};

const STYLE: &str = "
:root{color-scheme:light dark}body{margin:0;padding:20px 16px;font:15px/1.5 system-ui,sans-serif}main{max-width:560px;margin:auto}
h1{font-size:20px}form{display:grid;gap:12px}label{display:grid;gap:4px;font-weight:600}.check{display:flex;align-items:center;gap:8px}
input,textarea,button{font:inherit}input,textarea{box-sizing:border-box;padding:8px;border:1px solid;border-radius:6px;width:100%}.check input{width:auto}
button{justify-self:start;padding:8px 16px}.hp{position:absolute;left:-10000px;width:1px;height:1px;overflow:hidden}.error{font-weight:600}
";

/// Renders public field hints, preserving entered values on validation errors.
pub(super) fn render_form(
	definition: &GraphDefinition,
	settings: &FormSettings,
	action: &str,
	fields: &BTreeMap<String, String>,
	message: &str,
) -> String {
	let title = settings
		.title
		.as_deref()
		.or(definition.title.as_deref())
		.unwrap_or(&definition.name);
	let mut body = String::new();
	let _ = write!(body, "<h1>{}</h1>", escape(title));
	if let Some(intro) = &settings.intro {
		let _ = write!(body, "<p>{}</p>", escape(intro));
	}
	if !message.is_empty() {
		let _ = write!(
			body,
			"<p class=\"error\" role=\"alert\">{}</p>",
			escape(message)
		);
	}
	let _ = write!(body, "<form method=\"post\" action=\"{}\">", escape(action));
	for name in &settings.fields {
		let value = fields.get(name).map_or("", String::as_str);
		render_field(&mut body, name, &definition.inputs[name], value);
	}
	body.push_str("<div class=\"hp\" aria-hidden=\"true\"><label>Website<input name=\"_website\" tabindex=\"-1\" autocomplete=\"off\"></label></div>");
	if let Some(site_key) = &settings.site_key {
		let _ = write!(
			body,
			"<div class=\"cf-turnstile\" data-sitekey=\"{}\"></div>",
			escape(site_key)
		);
	}
	let _ = write!(
		body,
		"<button type=\"submit\">{}</button></form>",
		escape(settings.submit.as_deref().unwrap_or("Send"))
	);
	page(title, &body, settings.site_key.is_some())
}

/// Renders the accepted submission or indistinguishable honeypot result.
pub(super) fn render_form_done(settings: &FormSettings) -> String {
	let heading = settings
		.thanks
		.as_deref()
		.unwrap_or("Thank you. We have your message.");
	page(
		settings.title.as_deref().unwrap_or("Thank you"),
		&format!("<h1>{}</h1>", escape(heading)),
		false,
	)
}

/// Writes a label and one schema-derived control.
fn render_field(html: &mut String, name: &str, field: &ValueDefinition, submitted: &str) {
	let editor = field.editor.as_ref().unwrap_or(&Value::Null);
	let label = editor
		.get("label")
		.and_then(Value::as_str)
		.map_or_else(|| humanize(name), String::from);
	let lower = name.to_ascii_lowercase();
	let label = escape(&label);
	let name = escape(name);
	if field.r#type == ValueKind::Boolean {
		let checked = if submitted == "on" { " checked" } else { "" };
		let _ = write!(html, "<label class=\"check\" for=\"f-{name}\"><input id=\"f-{name}\" type=\"checkbox\" name=\"{name}\"{checked}> {label}</label>");
		return;
	}
	let required = if field.required { " required" } else { "" };
	let placeholder = editor
		.get("placeholder")
		.and_then(Value::as_str)
		.filter(|value| !value.is_empty())
		.map_or_else(String::new, |value| {
			format!(" placeholder=\"{}\"", escape(value))
		});
	let rows = editor.get("rows").and_then(Value::as_u64);
	let long_text = rows.is_some_and(|rows| rows > 1)
		|| [
			"message",
			"comment",
			"description",
			"note",
			"body",
			"details",
		]
		.iter()
		.any(|word| lower.contains(word));
	let _ = write!(html, "<label for=\"f-{name}\">{label}");
	let value = escape(submitted);
	if long_text {
		let rows = rows.filter(|rows| *rows > 0).unwrap_or(5);
		let _ = write!(html, "<textarea id=\"f-{name}\" name=\"{name}\" rows=\"{rows}\"{required}{placeholder}>{value}</textarea>");
	} else {
		let email = lower.contains("email") || lower.contains("e-mail");
		let telephone = lower.contains("phone") || lower.contains("tel");
		let kind = match field.r#type {
			ValueKind::Number => "number",
			_ if email => "email",
			_ if telephone => "tel",
			_ => "text",
		};
		let autocomplete = if email {
			"email"
		} else if lower == "name"
			|| lower.contains("fullname")
			|| lower.contains("full-name")
			|| lower.contains("full_name")
		{
			"name"
		} else if telephone {
			"tel"
		} else {
			"on"
		};
		let _ = write!(html, "<input id=\"f-{name}\" type=\"{kind}\" name=\"{name}\" value=\"{value}\" autocomplete=\"{autocomplete}\"{required}{placeholder}>");
	}
	html.push_str("</label>");
}

/// Wraps an already-escaped form document in the standard page shell.
fn page(title: &str, body: &str, challenge: bool) -> String {
	let script = if challenge {
		"<script src=\"https://challenges.cloudflare.com/turnstile/v0/api.js\" async defer></script>"
	} else {
		""
	};
	format!("<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>{}</title><style>{STYLE}</style>{script}</head><body><main>{body}</main></body></html>", escape(title))
}

/// Produces a readable label from a camel-case or delimited source name.
fn humanize(name: &str) -> String {
	let mut label = String::new();
	let mut previous_lower = false;
	for letter in name.chars() {
		if letter == '_'
			|| letter == '-'
			|| letter.is_whitespace()
			|| (previous_lower && letter.is_ascii_uppercase())
		{
			label.push(' ');
		}
		if letter != '_' && letter != '-' && !letter.is_whitespace() {
			label.extend(letter.to_lowercase());
		}
		previous_lower = letter.is_ascii_lowercase();
	}
	upper_first(&label.split_whitespace().collect::<Vec<_>>().join(" "))
}

/// Capitalizes the first character of a field name or validation message.
pub(super) fn upper_first(text: &str) -> String {
	let mut characters = text.chars();
	let Some(first) = characters.next() else {
		return String::new();
	};
	first.to_uppercase().chain(characters).collect()
}

/// Escapes content used as HTML text or in a quoted attribute.
fn escape(text: &str) -> String {
	let mut escaped = String::with_capacity(text.len());
	for character in text.chars() {
		match character {
			'&' => escaped.push_str("&amp;"),
			'<' => escaped.push_str("&lt;"),
			'>' => escaped.push_str("&gt;"),
			'"' => escaped.push_str("&quot;"),
			'\'' => escaped.push_str("&#39;"),
			_ => escaped.push(character),
		}
	}
	escaped
}
