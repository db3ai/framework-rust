//! Immutable typed configuration with validated dot paths and explicit environment fallback.

mod env;
pub(crate) use env::{is_ecmascript_space, parse_number};
pub(crate) use env::trim as trim_ecmascript;
pub use env::{define_config, Env};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashMap;

/// Invalid paths and typed configuration values are operational configuration failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfigError(pub String);
impl std::fmt::Display for ConfigError {
	/// Formats the setting name or shape without exposing its stored value.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}
impl std::error::Error for ConfigError {}
/// Immutable JSON object; stored null and empty values are distinct from absence.
#[derive(Clone, Default)]
pub struct Config {
	values: serde_json::Map<String, Value>,
}
impl Config {
	/// Preserves the original flat string bootstrap API.
	pub fn new(values: HashMap<String, String>) -> Self {
		Self {
			values: values
				.into_iter()
				.map(|(key, value)| (key, Value::String(value)))
				.collect(),
		}
	}
	/// Accepts a nested configuration object without converting its types.
	pub fn from_json(values: Value) -> Result<Self, ConfigError> {
		match values {
			Value::Object(values) => Ok(Self { values }),
			_ => Err(ConfigError("configuration must be an object".into())),
		}
	}
	/// Returns all immutable configuration values.
	pub fn all(&self) -> &serde_json::Map<String, Value> {
		&self.values
	}
	/// Resolves own-object properties only; arrays are not traversed by dot paths.
	pub fn value(&self, path: &str) -> Result<Option<&Value>, ConfigError> {
		if path.split('.').any(str::is_empty) {
			return Err(ConfigError(
				"configuration path contains an empty segment".into(),
			));
		}
		let mut parts = path.split('.');
		let mut current = self
			.values
			.get(parts.next().expect("validated config path"));
		for part in parts {
			current = current
				.and_then(Value::as_object)
				.and_then(|object| object.get(part));
		}
		Ok(current)
	}
	/// Deserializes a setting into an application-owned typed value.
	pub fn read<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>, ConfigError> {
		self.value(path)?
			.map(|value| {
				serde_json::from_value(value.clone())
					.map_err(|_| ConfigError(format!("configuration {path} has the wrong type")))
			})
			.transpose()
	}
	/// Applies a typed fallback only when a setting is absent.
	pub fn get_or<T: DeserializeOwned>(&self, path: &str, fallback: T) -> Result<T, ConfigError> {
		Ok(self.read(path)?.unwrap_or(fallback))
	}
	/// Retrieves a string setting through either a flat key or validated dot path.
	pub fn get(&self, key: &str) -> Option<&str> {
		self.values
			.get(key)
			.or_else(|| self.value(key).ok().flatten())
			.and_then(Value::as_str)
	}
	/// Tests existence, including null, without reading environment variables.
	pub fn contains(&self, path: &str) -> Result<bool, ConfigError> {
		Ok(self.value(path)?.is_some())
	}
	/// Preserves the string bootstrap existence helper, including explicit empty values.
	pub fn has(&self, key: &str) -> bool {
		self.values.contains_key(key) || self.contains(key).unwrap_or(false)
	}
	/// Uses environment fallback only when the explicit setting is absent.
	pub fn get_or_env(&self, key: &str) -> Option<String> {
		let value = if self.has(key) {
			self.get(key).map(str::to_owned)
		} else {
			std::env::var(key).ok()
		};
		value
			.map(|value| value.trim().to_owned())
			.filter(|value| !value.is_empty())
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
