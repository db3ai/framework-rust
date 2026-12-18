//! Canonical application links independent of the active HTTP transport.

use crate::config::{Config, Env, trim_ecmascript};

/// Parses raw form input, prepending the supplied scheme when input omits a scheme and authority separator.
pub(crate) fn parse_form(input: &str, default_scheme: &str) -> Result<url::Url, url::ParseError> {
	let has_scheme = input.split_once("://").is_some_and(|(scheme, _)| {
		scheme
			.as_bytes()
			.first()
			.is_some_and(u8::is_ascii_alphabetic)
			&& scheme.bytes().all(|character| {
				character.is_ascii_alphanumeric() || matches!(character, b'+' | b'-' | b'.')
			})
	});
	if has_scheme {
		url::Url::parse(input)
	} else {
		url::Url::parse(&format!("{default_scheme}://{input}"))
	}
}

/// Public origin configuration for one application.
#[derive(Clone, Debug, Default)]
pub struct UrlOptions {
	/// Explicit public URL, taking precedence over environment configuration.
	pub base_url: Option<String>,
	/// Local browser port used when no public URL is configured.
	pub local_port: Option<u16>,
}

/// Failure to resolve a usable public application URL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UrlError {
	/// Neither an explicit URL, environment setting, nor local port was supplied.
	MissingBaseUrl,
	/// The configured URL could not be parsed.
	InvalidBaseUrl,
	/// The configured URL must use HTTP or HTTPS.
	InvalidScheme,
	/// The local browser port must be nonzero.
	InvalidLocalPort,
}

impl std::fmt::Display for UrlError {
	/// Describes an invalid URL setting without printing its value.
	fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		output.write_str(match self {
			Self::MissingBaseUrl => "application base URL is not configured",
			Self::InvalidBaseUrl => "application base URL is invalid",
			Self::InvalidScheme => "application base URL must use http or https",
			Self::InvalidLocalPort => "application local port must be between 1 and 65535",
		})
	}
}

impl std::error::Error for UrlError {}

/// Builds canonical links for API, jobs, and other application services.
pub struct UrlGenerator {
	base_url: String,
}

impl UrlGenerator {
	/// Resolves one public URL from explicit options, app config, or local port.
	pub fn new(options: &UrlOptions, config: &Config) -> Result<Self, UrlError> {
		let environment = Env::process();
		Self::resolve(options, |key| {
			if config.has(key) {
				config.get(key).map(str::to_owned)
			} else {
				environment.string(key)
			}
		})
	}

	/// Resolves a canonical URL using an environment reader supplied by the app.
	pub fn from_env(options: &UrlOptions, env: &Env) -> Result<Self, UrlError> {
		Self::resolve(options, |key| env.string(key))
	}

	/// Selects the first nonempty setting before validating its URL.
	fn resolve(
		options: &UrlOptions,
		lookup: impl Fn(&str) -> Option<String>,
	) -> Result<Self, UrlError> {
		let configured = options
			.base_url
			.as_ref()
			.filter(|value| !value.is_empty())
			.cloned()
			.or_else(|| lookup("APP_URL").filter(|value| !value.is_empty()))
			.or_else(|| lookup("PUBLIC_APP_URL").filter(|value| !value.is_empty()));
		let base_url = match configured {
			Some(value) => {
				let normalized = trim_ecmascript(&value).trim_end_matches('/');
				let parsed = url::Url::parse(normalized).map_err(|_| UrlError::InvalidBaseUrl)?;
				if !matches!(parsed.scheme(), "http" | "https") {
					return Err(UrlError::InvalidScheme);
				}
				normalized.to_owned()
			}
			None => match options.local_port {
				Some(0) => return Err(UrlError::InvalidLocalPort),
				Some(port) => format!("http://localhost:{port}"),
				None => return Err(UrlError::MissingBaseUrl),
			},
		};
		Ok(Self { base_url })
	}

	/// Returns the normalized browser-facing application base URL.
	pub fn base_url(&self) -> &str {
		&self.base_url
	}

	/// Resolves an absolute or relative URL reference against the public base.
	pub fn to(&self, path: &str) -> Result<String, url::ParseError> {
		url::Url::parse(&format!("{}/", self.base_url))?
			.join(path)
			.map(|url| url.to_string())
	}
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
