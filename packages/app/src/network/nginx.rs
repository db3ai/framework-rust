//! Read-only route inventory from an Nginx configuration snapshot.

use serde::Serialize;
use std::collections::{BTreeMap, HashSet};

/// One server location, including the target and any fallback to a named location.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NginxLocation<'a> {
	/// Path and optional location modifier.
	pub path: String,
	/// Host, upstream name or variable from the first HTTP proxy destination.
	pub proxy_pass: Option<&'a str>,
	/// Arguments of the first direct return directive.
	pub returns: Option<String>,
	/// The first named location referenced by a direct error page.
	pub fallback: Option<&'a str>,
}

/// Listeners, names and direct locations of one server block.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct NginxServer<'a> {
	/// Listener arguments in configuration order.
	pub listen: Vec<String>,
	/// Server name arguments in configuration order.
	pub names: Vec<&'a str>,
	/// Direct locations, including named locations.
	pub locations: Vec<NginxLocation<'a>>,
}

/// The upstream and server inventory extracted from `nginx -T` text.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NginxRoutes<'a> {
	/// Nonempty upstream hosts, ordered by first occurrence with numeric ports removed.
	pub upstreams: BTreeMap<&'a str, Vec<&'a str>>,
	/// Distinct HTTP proxy targets in configuration order, excluding variables.
	pub proxy_passes: Vec<&'a str>,
	/// Server blocks in configuration order.
	pub servers: Vec<NginxServer<'a>>,
}

/// Parses upstream names, proxy destinations and server blocks from the supplied text.
pub fn parse_nginx_routes(config: &str) -> NginxRoutes<'_> {
	let directives = directives(config);
	let mut result = NginxRoutes::default();
	let mut seen = HashSet::new();
	for directive in &directives {
		if directive.hidden {
			continue;
		}
		match directive.name {
			"upstream" if directive.block => {
				result.upstreams.insert(
					directive.first(),
					upstream_hosts(&directives, &directive.children),
				);
			}
			"server" if directive.block => result
				.servers
				.push(read_server(&directives, &directive.children)),
			"proxy_pass" => {
				if let Some(host) =
					proxy_host(directive.first()).filter(|host| !host.starts_with('$'))
				{
					if seen.insert(host) {
						result.proxy_passes.push(host);
					}
				}
			}
			_ => {}
		}
	}
	result
}

/// The release role implied by an upstream name.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NginxUpstreamRole {
	/// An active, live or current target.
	Active,
	/// A previous, standby, backup or old target.
	Previous,
	/// A target without a release suffix.
	Direct,
}

/// Reads the release role from the final underscore- or hyphen-delimited part of a name.
pub fn upstream_role(name: &str) -> NginxUpstreamRole {
	match name.rsplit(['_', '-']).next().unwrap_or_default() {
		"active" | "live" | "current" => NginxUpstreamRole::Active,
		"previous" | "standby" | "backup" | "old" => NginxUpstreamRole::Previous,
		_ => NginxUpstreamRole::Direct,
	}
}

/// One parsed header and the indices of its direct children.
struct Directive<'a> {
	name: &'a str,
	args: Vec<&'a str>,
	children: Vec<usize>,
	block: bool,
	hidden: bool,
}

impl<'a> Directive<'a> {
	/// Returns the first argument or the empty value used for an absent argument.
	fn first(&self) -> &'a str {
		self.args.first().copied().unwrap_or_default()
	}
}

/// Parses headers with a stack of open directives and leaves MIME types descendants out of the inventory.
fn directives(config: &str) -> Vec<Directive<'_>> {
	let mut entries = Vec::<Directive>::new();
	let mut parents = Vec::<usize>::new();
	let mut words = Vec::new();
	for token in (Tokens { remaining: config }) {
		match token {
			";" if words.is_empty() => {}
			";" | "{" => {
				let mut header = std::mem::take(&mut words).into_iter();
				let block = token == "{";
				let index = entries.len();
				let mut hidden = false;
				if let Some(&parent) = parents.last() {
					let parent = &mut entries[parent];
					parent.children.push(index);
					hidden = parent.hidden || parent.name == "types";
				}
				entries.push(Directive {
					name: header.next().unwrap_or_default(),
					args: header.collect(),
					children: Vec::new(),
					block,
					hidden,
				});
				if block {
					parents.push(index);
				}
			}
			"}" => {
				if parents.pop().is_none() {
					break;
				}
				words.clear();
			}
			_ => words.push(token),
		}
	}
	entries
}

/// Collects distinct nonempty direct host targets for one upstream.
fn upstream_hosts<'a>(entries: &[Directive<'a>], children: &[usize]) -> Vec<&'a str> {
	let mut seen = HashSet::new();
	children
		.iter()
		.map(|index| &entries[*index])
		.filter(|child| child.name == "server")
		.map(|child| strip_host_port(child.first()))
		.filter(|host| !host.is_empty() && seen.insert(*host))
		.collect()
}

/// Reads the directives owned directly by one server block.
fn read_server<'a>(entries: &[Directive<'a>], children: &[usize]) -> NginxServer<'a> {
	let mut server = NginxServer::default();
	for index in children {
		let child = &entries[*index];
		match child.name {
			"listen" => server.listen.push(child.args.join(" ")),
			"server_name" => server.names.extend(child.args.iter().copied()),
			"location" if child.block => server.locations.push(read_location(entries, child)),
			_ => {}
		}
	}
	server
}

/// Reads the first proxy, return and named error page directly inside a location.
fn read_location<'a>(entries: &[Directive<'a>], location: &Directive<'a>) -> NginxLocation<'a> {
	let mut result = NginxLocation {
		path: location.args.join(" "),
		..NginxLocation::default()
	};
	let mut seen_proxy = false;
	for index in &location.children {
		let child = &entries[*index];
		match child.name {
			"proxy_pass" if !seen_proxy => {
				seen_proxy = true;
				result.proxy_pass = proxy_host(child.first());
			}
			"return" if result.returns.is_none() => result.returns = Some(child.args.join(" ")),
			"error_page" if result.fallback.is_none() => {
				result.fallback = child
					.args
					.last()
					.copied()
					.filter(|value| value.starts_with('@'));
			}
			_ => {}
		}
	}
	result
}

/// Extracts the authority from an HTTP destination and excludes empty or Unix socket targets.
fn proxy_host(value: &str) -> Option<&str> {
	let host = value
		.strip_prefix("http://")
		.or_else(|| value.strip_prefix("https://"))?;
	let end = host
		.find(|char| char == '/' || nginx_whitespace(char))
		.unwrap_or(host.len());
	let host = strip_host_port(&host[..end]);
	(!host.is_empty()).then_some(host)
}

/// Drops Unix socket targets and trailing decimal port suffixes.
fn strip_host_port(target: &str) -> &str {
	if target.starts_with("unix:") && !target.contains(['\r', '\n', '\u{2028}', '\u{2029}']) {
		return "";
	}
	match target.rsplit_once(':') {
		Some((host, port))
			if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()) =>
		{
			host
		}
		_ => target,
	}
}

/// Tokenizes a configuration snapshot without copying words or quoted contents.
struct Tokens<'a> {
	remaining: &'a str,
}

impl<'a> Iterator for Tokens<'a> {
	type Item = &'a str;

	/// Reads one delimiter or word after skipping ignored whitespace and comments.
	fn next(&mut self) -> Option<Self::Item> {
		loop {
			let char = self.remaining.chars().next()?;
			match char {
				char if nginx_whitespace(char) => {
					self.remaining = &self.remaining[char.len_utf8()..]
				}
				'#' => {
					self.remaining = self
						.remaining
						.split_once('\n')
						.map_or("", |(_, after)| after)
				}
				'{' | '}' | ';' => {
					let (token, remaining) = self.remaining.split_at(1);
					self.remaining = remaining;
					return Some(token);
				}
				'"' | '\'' => return Some(self.quoted(char)),
				_ => {
					let end = self
						.remaining
						.find(|char| nginx_whitespace(char) || matches!(char, '{' | '}' | ';'))
						.unwrap_or(self.remaining.len());
					let (token, remaining) = self.remaining.split_at(end);
					self.remaining = remaining;
					return Some(token);
				}
			}
		}
	}
}

impl<'a> Tokens<'a> {
	/// Removes the quotes around a word and preserves any escapes in its contents.
	fn quoted(&mut self, quote: char) -> &'a str {
		let text = &self.remaining[1..];
		let mut characters = text.char_indices();
		while let Some((position, char)) = characters.next() {
			if char == quote {
				self.remaining = &text[position + 1..];
				return &text[..position];
			}
			if char == '\\' {
				characters.next();
			}
		}
		self.remaining = "";
		text
	}
}

/// Matches the whitespace accepted by the shared TypeScript parser.
fn nginx_whitespace(char: char) -> bool {
	char == '\u{feff}' || (char != '\u{85}' && char.is_whitespace())
}
