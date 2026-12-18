use std::collections::BTreeMap;

/// Display metadata parsed from a user agent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UserAgentDescription {
	pub browser: Option<String>,
	pub operating_system: Option<String>,
	pub device: Option<String>,
}

/// Applies the same ordered browser, operating-system and device rules as TypeScript.
pub fn describe_user_agent(agent: &str) -> UserAgentDescription {
	let browser = identify(
		agent,
		&[
			("Edge", &["Edg/", "Edge/", "EdgA/", "EdgiOS/"]),
			("Opera", &["OPR/", "Opera"]),
			("Firefox", &["Firefox/", "FxiOS/"]),
			("Chrome", &["CriOS/", "Chrome/"]),
			("Safari", &["Safari/"]),
		],
	);
	let operating_system = identify(
		agent,
		&[
			("iOS", &["iPhone", "iPad", "iPod"]),
			("Android", &["Android"]),
			("macOS", &["Mac OS X", "Macintosh"]),
			("Windows", &["Windows"]),
			("ChromeOS", &["CrOS"]),
			("Linux", &["Linux"]),
		],
	);
	let device = if agent.contains("iPhone") {
		Some("iPhone")
	} else if agent.contains("iPad") {
		Some("iPad")
	} else if agent.contains("Android") {
		Some(if agent.contains("Mobile") {
			"Phone"
		} else {
			"Tablet"
		})
	} else {
		operating_system.map(|_| "Computer")
	};
	UserAgentDescription {
		browser: browser.map(str::to_owned),
		operating_system: operating_system.map(str::to_owned),
		device: device.map(str::to_owned),
	}
}

/// Returns the first matching label, so derivative browsers win over their engine.
fn identify<'a>(agent: &str, rules: &'a [(&str, &[&str])]) -> Option<&'a str> {
	rules
		.iter()
		.find(|(_, tags)| tags.iter().any(|tag| agent.contains(tag)))
		.map(|(name, _)| *name)
}

/// Names the session using the explicit name, browser and recognized platform.
pub fn session_label(
	name: Option<&str>,
	browser: Option<&str>,
	system: Option<&str>,
	device: Option<&str>,
) -> String {
	match (
		name.filter(|value| !value.is_empty()).or(browser),
		system.or(device),
	) {
		(Some(name), Some(place)) if !name.is_empty() && !place.is_empty() => {
			format!("{name} ({place})")
		}
		(Some(name), _) if !name.is_empty() => name.to_owned(),
		(_, Some(place)) if !place.is_empty() => place.to_owned(),
		_ => "Unknown device".to_owned(),
	}
}

/// Reads the location headers from an app-authorized ingress without a lookup service.
pub fn request_location(headers: &BTreeMap<String, String>) -> Option<String> {
	let parts: Vec<_> = ["cf-ipcity", "cf-region", "cf-ipcountry"]
		.iter()
		.filter_map(|name| headers.get(*name))
		.filter(|value| !matches!(value.as_str(), "" | "XX" | "T1"))
		.map(|value| decode_location(value))
		.collect();
	(!parts.is_empty()).then(|| parts.join(", "))
}

/// Decodes a location component while preserving undecodable header text.
fn decode_location(value: &str) -> String {
	let bytes = value.as_bytes();
	if bytes.iter().enumerate().any(|(index, byte)| {
		*byte == b'%'
			&& !bytes
				.get(index + 1..index + 3)
				.is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
	}) {
		return value.to_owned();
	}
	percent_encoding::percent_decode_str(value)
		.decode_utf8()
		.map_or_else(|_| value.to_owned(), |decoded| decoded.into_owned())
}
