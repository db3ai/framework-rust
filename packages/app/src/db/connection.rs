//! Reads shared MySQL or MariaDB connection settings at the application boundary.

use crate::config::{trim_ecmascript, ConfigError, Env};
use super::Dialect;
use std::net::Ipv6Addr;
use url::Url;

/// Resolved connection settings, including credentials excluded from formatting.
pub struct MySqlSettings {
	dialect: Dialect,
	url: Url,
	minimum: u32,
	maximum: u32,
}

impl MySqlSettings {
	/// Resolves the common database environment contract.
	pub fn from_env(env: &Env) -> Result<Self, ConfigError> {
		Self::with_overrides(env, None, None)
	}

	/// Resolves options with precedence for an explicit host URL or pool maximum.
	pub fn with_overrides(
		env: &Env,
		url_override: Option<&str>,
		maximum_override: Option<u32>,
	) -> Result<Self, ConfigError> {
		let minimum = connection_integer(env, "DB_POOL_MIN", 0, 0, i32::MAX as u32)?;
		let maximum = match maximum_override {
			Some(value) => value.max(1),
			None => connection_integer(env, "DB_POOL_MAX", 10, 1, i32::MAX as u32)?,
		};
		if maximum_override.is_none() && minimum > maximum {
			return Err(ConfigError(
				"DB_POOL_MIN must be no greater than DB_POOL_MAX".into(),
			));
		}
		let minimum = minimum.min(maximum);

		let name = lookup(env, "DB_CONNECTION", "mysql2");
		let selected = Dialect::resolve(&name);
		let dialect = if selected.as_ref().ok() == Some(&Dialect::MariaDb) {
			Dialect::MariaDb
		} else {
			Dialect::MySql
		};
		let url = match url_override {
			Some(url) => connection_from_url(url)?,
			None => {
				if !matches!(selected, Ok(Dialect::MySql | Dialect::MariaDb)) {
					return Err(ConfigError(
						"DB_CONNECTION must select mysql, mysql2 or mariadb".into(),
					));
				}
				match env.string("DATABASE_URL").filter(|url| !url.is_empty()) {
					Some(url) => connection_from_url(&url)?,
					None => connection_from_fields(env)?,
				}
			}
		};
		Ok(Self {
			dialect,
			url,
			minimum,
			maximum,
		})
	}

	/// Returns the selected SQL dialect label.
	pub fn dialect_name(&self) -> &str {
		self.dialect.name()
	}

	/// Returns the field storage conventions selected by these database settings.
	pub fn dialect(&self) -> Dialect {
		self.dialect
	}

	/// Returns the sensitive connection URL for the application-owned driver.
	pub fn url(&self) -> &Url {
		&self.url
	}

	/// Returns initial and maximum connection counts in that order.
	pub fn pool_limits(&self) -> (u32, u32) {
		(self.minimum, self.maximum)
	}
}

/// Builds a connection URL from portable individual settings.
fn connection_from_fields(env: &Env) -> Result<Url, ConfigError> {
	let name = env
		.string("DB_DATABASE")
		.filter(|value| !value.is_empty())
		.ok_or_else(|| ConfigError("DB_DATABASE is required".into()))?;
	let port = connection_integer(env, "DB_PORT", 3306, 1, 65535)? as u16;
	let mut host = lookup(env, "DB_HOST", "127.0.0.1");
	if let Ok(address) = host.parse::<Ipv6Addr>() {
		host = format!("[{address}]");
	}
	let mut endpoint = Url::parse("mysql://127.0.0.1").expect("the default database URL is valid");
	endpoint
		.set_host(Some(&host))
		.map_err(|_| ConfigError("invalid DB_HOST".into()))?;
	endpoint
		.set_port(Some(port))
		.map_err(|_| ConfigError("invalid DB_PORT".into()))?;
	// Userinfo setters retain percent escapes. Preserve literal percent signs in raw settings.
	endpoint
		.set_username(&lookup(env, "DB_USER", "root").replace('%', "%25"))
		.map_err(|_| ConfigError("invalid DB_USER".into()))?;
	endpoint
		.set_password(Some(&lookup(env, "DB_PASSWORD", "").replace('%', "%25")))
		.map_err(|_| ConfigError("invalid DB_PASSWORD".into()))?;
	endpoint
		.path_segments_mut()
		.map_err(|_| ConfigError("invalid DB_DATABASE".into()))?
		.push(&name);
	Ok(endpoint)
}

/// Normalizes MySQL protocol aliases while preserving encoded credentials and driver options.
fn connection_from_url(value: &str) -> Result<Url, ConfigError> {
	let mut endpoint = Url::parse(trim_ecmascript(value))
		.map_err(|_| ConfigError("invalid DATABASE_URL".into()))?;
	if !matches!(endpoint.scheme(), "mysql" | "mysql2" | "mariadb") {
		return Err(ConfigError(
			"DATABASE_URL must use mysql, mysql2 or mariadb".into(),
		));
	}
	endpoint
		.set_scheme("mysql")
		.map_err(|_| ConfigError("invalid DATABASE_URL".into()))?;
	let port = endpoint.port().unwrap_or(3306);
	if port == 0 {
		return Err(ConfigError("invalid port in DATABASE_URL".into()));
	}
	if !endpoint.has_host() {
		endpoint
			.set_host(Some("127.0.0.1"))
			.map_err(|_| ConfigError("invalid host in DATABASE_URL".into()))?;
	}
	endpoint
		.set_port(Some(port))
		.map_err(|_| ConfigError("invalid port in DATABASE_URL".into()))?;
	Ok(endpoint)
}

/// Reads a value with the common fallback for an absent or empty setting.
fn lookup(env: &Env, name: &str, fallback: &str) -> String {
	env.string(name)
		.filter(|value| !value.is_empty())
		.unwrap_or_else(|| fallback.to_owned())
}

/// Validates an integer port or pool setting without printing its input.
fn connection_integer(
	env: &Env,
	name: &str,
	fallback: u32,
	lower: u32,
	upper: u32,
) -> Result<u32, ConfigError> {
	let number = env.integer_number(name);
	match number {
		Ok(Some(number)) if number >= f64::from(lower) && number <= f64::from(upper) => {
			Ok(number as u32)
		}
		Ok(None) => Ok(fallback),
		_ => Err(ConfigError(format!(
			"{name} must be an integer from {lower} to {upper}"
		))),
	}
}
