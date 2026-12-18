//! Link targets for application-owned content displayed from Markdown.

/// An application-defined view with an optional immutable version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewRef<'a> {
	pub kind: &'a str,
	pub id: &'a str,
	pub version: Option<&'a str>,
}

/// Formats a validated Markdown target. Without a version, the owner resolves the current view.
pub fn view_link(reference: ViewRef<'_>) -> Option<String> {
	if !valid_ref(&reference) {
		return None;
	}
	let ViewRef { kind, id, version } = reference;
	Some(match version {
		Some(version) => format!("view:{kind}/{id}@{version}"),
		None => format!("view:{kind}/{id}"),
	})
}

/// Parses a view target without decoding escapes, resolving permissions or navigating any URL.
pub fn parse_view_link(href: &str) -> Option<ViewRef<'_>> {
	let (kind, member) = href.trim().strip_prefix("view:")?.split_once('/')?;
	let (id, version) = match member.split_once('@') {
		Some((id, version)) => (id, Some(version)),
		None => (member, None),
	};
	let reference = ViewRef { kind, id, version };
	valid_ref(&reference).then_some(reference)
}

/// Checks the protocol's ASCII kind and opaque identifiers before parsing or formatting.
fn valid_ref(reference: &ViewRef<'_>) -> bool {
	let kind = reference.kind.as_bytes();
	kind.len() <= 32
		&& kind.first().is_some_and(u8::is_ascii_lowercase)
		&& kind[1..]
			.iter()
			.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
		&& valid_part(reference.id)
		&& reference.version.is_none_or(valid_part)
}

/// Accepts a nonempty opaque identifier of at most 128 ASCII characters.
fn valid_part(part: &str) -> bool {
	(1..=128).contains(&part.len())
		&& part
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-'))
}

#[cfg(test)]
mod tests {
	use super::*;
	use serde::Deserialize;
	use std::path::PathBuf;

	#[derive(Deserialize)]
	struct Case {
		href: String,
		kind: Option<String>,
		id: Option<String>,
		version: Option<String>,
	}

	/// Exercises the public parser and formatter against the edition-independent link cases.
	#[test]
	#[ignore = "requires the shared contracts directory"]
	fn shared_view_links_contract() {
		let root =
			PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
		let fixtures = std::fs::read(root.join("fixtures/view-links-v1.json")).unwrap();
		let fixtures: Vec<Case> = serde_json::from_slice(&fixtures).unwrap();
		for case in &fixtures {
			let expected = case.kind.as_deref().map(|kind| ViewRef {
				kind,
				id: case.id.as_deref().unwrap(),
				version: case.version.as_deref(),
			});
			let parsed = parse_view_link(&case.href);
			assert_eq!(parsed, expected, "{}", case.href);
			if let Some(reference) = parsed {
				assert_eq!(view_link(reference).as_deref(), Some(case.href.trim()));
			}
		}
	}
}
