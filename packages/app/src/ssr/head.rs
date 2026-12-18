//! Request-local head tags with element-specific attributes and URL checks.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use regex::{Captures, Regex};
use serde_json::Value;
use url::Url;

use super::escape_html_text;

/// Attributes for a head element. Null and false omit an attribute.
/// Strings and numbers become quoted attributes, and true becomes a bare flag.
pub type HeadAttributes = BTreeMap<String, Value>;

/// Trusted application script or structured JSON-LD document.
#[derive(Clone, Debug, Default)]
pub struct HeadScript {
	/// Element attributes admitted by the script allowlist.
	pub attributes: HeadAttributes,
	/// Trusted JavaScript or serialized data. This string is not a script sanitizer.
	pub content: String,
}

/// Browser title, meta tags, link tags and scripts prepared for one rendered request.
#[derive(Clone, Debug, Default)]
pub struct DocumentHead {
	/// Plain text for the title element.
	pub title: String,
	/// Ordered meta elements.
	pub meta: Vec<HeadAttributes>,
	/// Ordered links, including canonical and stylesheet resources.
	pub link: Vec<HeadAttributes>,
	/// Ordered trusted application scripts and structured data.
	pub script: Vec<HeadScript>,
}

const META: &[&str] = &["charset", "content", "itemprop", "name", "property"];
const LINK: &[&str] = &[
	"as",
	"crossorigin",
	"fetchpriority",
	"href",
	"hreflang",
	"integrity",
	"media",
	"referrerpolicy",
	"rel",
	"sizes",
	"title",
	"type",
];
const SCRIPT: &[&str] = &[
	"async",
	"crossorigin",
	"defer",
	"fetchpriority",
	"integrity",
	"nonce",
	"nomodule",
	"referrerpolicy",
	"src",
	"type",
];
static SCRIPT_END: LazyLock<Regex> =
	LazyLock::new(|| Regex::new("(?i)</script").expect("valid script terminator pattern"));
static EXPLICIT_ORIGIN: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new("(?i)^(?:[a-z][a-z0-9+.-]*:|//)").expect("valid explicit origin pattern")
});
static DOCUMENT_ORIGIN: LazyLock<Url> =
	LazyLock::new(|| Url::parse("https://document.invalid/").expect("valid document origin"));

/// Escapes and renders head metadata for inclusion in a trusted HTML head element.
pub fn render_document_head(head: &DocumentHead) -> String {
	render_head_with_title(head, &head.title)
}

/// Renders the title selected by the document template with the supplied metadata.
pub(super) fn render_head_with_title(head: &DocumentHead, title: &str) -> String {
	let mut tags = Vec::new();
	if !title.is_empty() {
		tags.push(format!("<title>{}</title>", escape_html_text(title)));
	}
	for meta in &head.meta {
		tags.push(format!("<meta{}>", render_attributes(meta, META)));
	}
	for link in &head.link {
		tags.push(format!("<link{}>", render_attributes(link, LINK)));
	}
	for script in &head.script {
		let content = SCRIPT_END.replace_all(&script.content, |capture: &Captures<'_>| {
			format!(r"<\/{}", &capture[0][2..])
		});
		let content = content
			.replace('\u{2028}', "\\u2028")
			.replace('\u{2029}', "\\u2029");
		tags.push(format!(
			"<script{}>{content}</script>",
			render_attributes(&script.attributes, SCRIPT)
		));
	}
	tags.join("\n")
}

/// Applies the element's allowlist before writing quoted or boolean attributes.
fn render_attributes(attributes: &HeadAttributes, allowed: &[&str]) -> String {
	let mut result = String::new();
	for (name, value) in attributes {
		let name = name.to_ascii_lowercase();
		if !allowed.contains(&name.as_str()) {
			continue;
		}
		if matches!(name.as_str(), "href" | "src")
			&& !value
				.as_str()
				.is_some_and(|url| safe_head_url(url, name == "src"))
		{
			continue;
		}
		match value {
			Value::Bool(true) => result.push_str(&format!(" {name}")),
			Value::String(text) => {
				result.push_str(&format!(" {name}=\"{}\"", escape_html_text(text)))
			}
			Value::Number(number) => result.push_str(&format!(" {name}=\"{number}\"")),
			_ => {}
		}
	}
	result
}

/// Permits HTTP(S) links and requires script URLs to be relative to the current origin.
fn safe_head_url(value: &str, local_only: bool) -> bool {
	if value
		.chars()
		.any(|character| character == '\\' || character.is_ascii_control())
	{
		return false;
	}
	let value = value.trim();
	if value.is_empty() || local_only && EXPLICIT_ORIGIN.is_match(value) {
		return false;
	}
	DOCUMENT_ORIGIN
		.join(value)
		.is_ok_and(|target| matches!(target.scheme(), "http" | "https"))
}
