//! Resolves explicitly enabled Notes provider accounts for web, CLI and workers.

use super::DemoResult;
use db3_app::ai::{
	default_provider_endpoint, HttpProvider, HttpProviderBudget, Provider, ProviderChoice,
	ProviderRateLimiter, ProviderSelection,
};
use db3_app::db::Database;
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

/// Text selection and the independent OpenAI account for embeddings and images.
pub(super) struct AiConnections {
	pub providers: Vec<Arc<dyn Provider>>,
	pub defaults: Option<ProviderSelection>,
	pub auxiliary: Option<Arc<dyn Provider>>,
}

/// Keeps enabled accounts available to both the host default and app-owned overrides.
pub(super) fn configured(
	database: &Database,
	features: [Option<&ProviderSelection>; 2],
) -> DemoResult<AiConnections> {
	let mut order = provider_list("AI_PROVIDER_CHAIN")?;
	if order.is_empty() {
		order.push("openai".into());
	}
	let mut requested: HashSet<_> = order.iter().map(String::as_str).collect();
	for selection in features.into_iter().flatten() {
		if selection.is_empty() {
			requested.insert("openai");
		}
		requested.extend(selection.iter().map(|choice| choice.provider.as_str()));
	}
	let disabled = provider_list("AI_PROVIDER_DISABLED")?;
	let scope = setting("DB3_AI_RATE_LIMIT_SCOPE", None).unwrap_or_default();
	let budget = super::output_budget::configured(database)?;
	let ca_pem = setting("DB3_AI_CA_FILE", None)
		.map(std::fs::read)
		.transpose()
		.map_err(|error| std::io::Error::new(error.kind(), format!("Could not read DB3_AI_CA_FILE: {error}")))?;
	let auxiliary = connection(database, "openai", &scope, budget.as_ref(), ca_pem.as_deref())?
		.map(|provider| Arc::new(provider) as Arc<dyn Provider>);
	let mut providers = Vec::new();
	for name in ["openai", "openrouter", "groq", "xai", "deepseek"]
		.into_iter()
		.filter(|name| {
			requested.contains(name) && !disabled.iter().any(|disabled| disabled == name)
		}) {
		if name == "openai" {
			providers.extend(auxiliary.iter().cloned());
		} else if let Some(provider) = connection(database, name, &scope, budget.as_ref(), ca_pem.as_deref())? {
			providers.push(Arc::new(provider));
		}
	}
	if providers.is_empty() {
		return Err(std::io::Error::other(
			"No configured AI provider remains in AI_PROVIDER_CHAIN",
		)
		.into());
	}
	Ok(AiConnections {
		providers,
		defaults: Some(order.into_iter().map(ProviderChoice::named).collect()),
		auxiliary,
	})
}

/// Validates one ordered feature selection from server-only configuration.
pub(super) fn feature_selection(variable: &str) -> DemoResult<Option<ProviderSelection>> {
	let Some(raw) = setting(variable, None) else {
		return Ok(None);
	};
	let providers: ProviderSelection = serde_json::from_str(&raw).map_err(|_| {
		std::io::Error::other(format!(
			"{variable} must contain a JSON array of provider choices"
		))
	})?;
	for choice in &providers {
		if default_provider_endpoint(&choice.provider).is_none() {
			return Err(std::io::Error::other(format!(
				"{variable} contains an unknown AI provider"
			))
			.into());
		}
		if choice.model.as_deref().is_some_and(|model| {
			!model.is_empty() && (model.trim().is_empty() || model.len() > 255)
		}) {
			return Err(std::io::Error::other(format!(
				"{variable} contains an invalid pinned model"
			))
			.into());
		}
	}
	if providers.iter().any(|choice| {
		choice
			.model
			.as_deref()
			.is_some_and(|model| !model.is_empty())
	}) && providers
		.iter()
		.map(|choice| &choice.provider)
		.collect::<HashSet<_>>()
		.len() != providers.len()
	{
		return Err(std::io::Error::other(format!(
			"{variable} must use unique providers when pinning models"
		))
		.into());
	}
	Ok(Some(providers))
}

/// Validates named configuration without echoing rejected values.
fn provider_list(variable: &str) -> DemoResult<Vec<String>> {
	let Some(order) = setting(variable, None) else {
		return Ok(vec![]);
	};
	order
		.split(',')
		.map(|entry| {
			let name = entry.trim();
			default_provider_endpoint(name)
				.map(|_| name.to_owned())
				.ok_or_else(|| {
					std::io::Error::other(format!("{variable} contains an unknown AI provider"))
						.into()
				})
		})
		.collect()
}

/// Creates one configured account and keeps learned remote capacity separate for each provider.
fn connection(
	database: &Database,
	name: &str,
	scope: &str,
	budget: Option<&Arc<dyn HttpProviderBudget>>,
	ca_pem: Option<&[u8]>,
) -> DemoResult<Option<HttpProvider>> {
	let endpoint = default_provider_endpoint(name)
		.ok_or_else(|| std::io::Error::other("Unknown AI provider"))?;
	let prefix = name.to_ascii_uppercase();
	let openai = name == "openai";
	let Some(key) = setting(
		&format!("{prefix}_API_KEY"),
		openai.then_some("DB3_AI_API_KEY"),
	) else {
		return Ok(None);
	};
	let model = setting(&format!("{prefix}_MODEL"), openai.then_some("DB3_AI_MODEL"))
		.or_else(|| openai.then(|| "gpt-4.1-mini".into()));
	let base_url = if openai {
		setting("DB3_AI_BASE_URL", Some("OPENAI_BASE_URL"))
	} else {
		setting(&format!("{prefix}_BASE_URL"), None)
	}
	.unwrap_or_else(|| endpoint.base_url.into());
	let mut provider = HttpProvider::named(name, model.clone(), base_url, key)?;
	if let Some(pem) = ca_pem {
		provider = provider.with_additional_ca_bundle(pem)?;
	}
	if let Some(raw) = setting("DB3_NOTES_AI_INACTIVITY_TIMEOUT_MS", None) {
		let milliseconds = raw.parse::<i32>().ok()
			.filter(|value| *value > 0 && raw.bytes().all(|byte| byte.is_ascii_digit()))
			.ok_or("DB3_NOTES_AI_INACTIVITY_TIMEOUT_MS must be a positive millisecond integer")?;
		provider = provider.with_inactivity_timeout(Duration::from_millis(milliseconds as u64))?;
	}
	if let Some(budget) = budget {
		provider = provider.with_provider_budget(budget.clone());
	}
	if !scope.is_empty() {
		let account = if openai {
			scope.into()
		} else {
			format!("{scope}/{name}")
		};
		provider =
			provider.with_rate_limiter(ProviderRateLimiter::new(database.clone(), &account)?);
	}
	if openai {
		if let Some(threshold) = token_setting("DB3_NOTES_COMPACT_AFTER_TOKENS")? {
			provider = provider.with_compaction_threshold(threshold);
		}
		if let (Some(window), Some(model)) =
			(token_setting("DB3_NOTES_CONTEXT_WINDOW_TOKENS")?, model)
		{
			provider = provider.with_context_window(model, window);
		}
	}
	Ok(Some(provider))
}

/// Accepts an unsigned host-owned token setting, with zero selecting provider defaults.
fn token_setting(variable: &str) -> DemoResult<Option<NonZeroU32>> {
	setting(variable, None)
		.map(|value| {
			value.parse::<u32>().map(NonZeroU32::new).map_err(|_| {
				std::io::Error::other(format!("{variable} must be an unsigned integer")).into()
			})
		})
		.transpose()
		.map(Option::flatten)
}

/// Reads a common environment name with an optional legacy Rust alias.
fn setting(name: &str, alias: Option<&str>) -> Option<String> {
	std::env::var(name)
		.ok()
		.map(|value| value.trim().to_owned())
		.filter(|value| !value.is_empty())
		.or_else(|| alias.and_then(|name| setting(name, None)))
}
