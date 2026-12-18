//! Separates configured provider connections from each application's ordered selections.

use super::{Ai, AiError, ErrorKind, Provider, default_provider_endpoint};
use serde::{Deserialize, Serialize};

/// Selects a provider account with an optional pinned model for that attempt.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderChoice {
	pub provider: String,
	pub model: Option<String>,
}

/// Ordered choices. An absent selection inherits the app's default. An empty one selects OpenAI.
pub type ProviderSelection = Vec<ProviderChoice>;

impl ProviderChoice {
	/// Selects a configured account using its model default.
	pub fn named(provider: impl Into<String>) -> Self {
		Self {
			provider: provider.into(),
			model: None,
		}
	}
}

impl Ai {
	/// Lists the effective provider order and models without exposing endpoint or account credentials.
	pub fn provider_targets_for(
		&self,
		selection: Option<&ProviderSelection>,
		model: Option<&str>,
	) -> Result<Vec<(String, String)>, AiError> {
		Ok(self
			.provider_routes(selection, model)?
			.into_iter()
			.map(|(provider, model)| (provider.id().to_owned(), model.to_owned()))
			.collect())
	}

	/// Resolves a trusted selection against enabled connections and effective model precedence.
	pub(super) fn provider_routes<'a>(
		&'a self,
		selection: Option<&'a ProviderSelection>,
		model: Option<&'a str>,
	) -> Result<Vec<(&'a dyn Provider, &'a str)>, AiError> {
		let mut routes = Vec::new();
		let configured = &self.options.providers;
		match selection.or(self.options.provider_selection.as_ref()) {
			None => {
				for (index, provider) in configured.iter().enumerate() {
					let effective = provider_model(index, provider.as_ref(), model);
					if !effective.trim().is_empty() {
						routes.push((provider.as_ref(), effective));
					}
				}
			}
			Some(choices) if choices.is_empty() => {
				if let Some(provider) = configured.iter().find(|provider| provider.id() == "openai")
				{
					let effective = provider_model(0, provider.as_ref(), model);
					if !effective.trim().is_empty() {
						routes.push((provider.as_ref(), effective));
					}
				}
			}
			Some(choices) => {
				for (index, choice) in choices.iter().enumerate() {
					let pinned = choice.model.as_deref().filter(|model| !model.is_empty());
					if pinned.is_some_and(|model| model.trim().is_empty() || model.len() > 255) {
						return Err(AiError::new(
							ErrorKind::Configuration,
							"AI selection contains an invalid pinned model",
						));
					}
					if let Some(provider) = configured
						.iter()
						.find(|provider| provider.id() == choice.provider)
					{
						let effective = pinned
							.unwrap_or_else(|| provider_model(index, provider.as_ref(), model));
						if !effective.trim().is_empty() {
							routes.push((provider.as_ref(), effective));
						}
					} else if default_provider_endpoint(&choice.provider).is_none() {
						return Err(AiError::new(
							ErrorKind::Configuration,
							"AI selection contains an unknown provider",
						));
					}
				}
			}
		}
		Ok(routes)
	}
}

/// Applies the call's model override to OpenAI and preserves the legacy custom primary provider API.
fn provider_model<'a>(index: usize, provider: &'a dyn Provider, model: Option<&'a str>) -> &'a str {
	let accepts_override = provider.id() == "openai"
		|| index == 0 && default_provider_endpoint(provider.id()).is_none();
	model
		.filter(|model| accepts_override && !model.trim().is_empty())
		.unwrap_or_else(|| provider.model())
}
