//! Verifies configured rates and the pinned cross-edition pricing contract.

use super::*;
use serde_json::json;

/// Prices the shared fixtures with the packaged data and the pinned effective instants.
#[test]
fn shared_provider_pricing() {
	let Ok(directory) = std::env::var("DB3_CONTRACTS_DIR") else {
		return;
	};
	let file = std::path::Path::new(&directory).join("fixtures/provider-pricing-v1.json");
	let examples: Vec<serde_json::Value> =
		serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
	let catalog = PricingCatalog::pinned_openai();
	for example in examples {
		let input = &example["usage"];
		let tier = input["serviceTier"].as_str().map(str::to_owned);
		let usage = TokenUsage {
			input_tokens: input["inputTokens"].as_u64(),
			output_tokens: input["outputTokens"].as_u64(),
			cached_tokens: input["cachedTokens"].as_u64(),
			cache_write_tokens: input["cacheWriteTokens"].as_u64(),
			cache_write_12h_tokens: input["cacheWrite12hTokens"].as_u64(),
			service_tier_reported: tier.is_some(),
			service_tier: tier,
			input_text_tokens: input["inputTextTokens"].as_u64(),
			input_image_tokens: input["inputImageTokens"].as_u64(),
			output_image_tokens: input["outputImageTokens"].as_u64(),
			cached_text_tokens: input["cachedTextTokens"].as_u64(),
			cached_image_tokens: input["cachedImageTokens"].as_u64(),
			..TokenUsage::default()
		};
		let when = chrono::DateTime::parse_from_rfc3339(
			example["asOf"].as_str().unwrap_or("2026-12-12T00:00:00Z"),
		)
		.unwrap()
		.to_utc();
		let model = example["model"].as_str().unwrap();
		let image = example["image"].as_bool().unwrap_or(false);
		assert_eq!(
			catalog.cost_at("openai", model, &usage, image, when).cost_usd,
			example["costUSD"].as_f64(),
			"{}",
			example["name"],
		);
		assert!(catalog.cost_at("openrouter", model, &usage, image, when).cost_usd.is_none());
	}
}

/// Requires confirmation before pricing any explicitly requested nonstandard processing tier.
#[tokio::test]
async fn default_pricing_requires_tier_confirmation() {
	for (reported, expected) in [(None, None), (Some("fast"), Some(0.0008))] {
		let mut payload = completion("measured");
		payload["model"] = json!("gpt-6.2-sol-2026-11-21");
		payload["usage"] = json!({"input_tokens":100, "output_tokens":20});
		if let Some(tier) = reported {
			payload["service_tier"] = json!(tier);
		}
		let endpoint = Server::start(move |request| {
			let (_, body) = request.split_once("\r\n\r\n").unwrap();
			let input: serde_json::Value = serde_json::from_str(body).unwrap();
			assert_eq!(input["service_tier"], "fast");
			(200, "application/json".into(), payload.to_string())
		}).await;
		let ai = ai(vec![provider(&endpoint, "openai", ApiStyle::Responses)]);
		let mut input = TextInput::new("Confirm processing", "A Notes request");
		input.model = Some("gpt-6.2-sol".into());
		let response = ai
			.generate_text_with_options(
				input,
				CallContext::default(),
				TextGenerationOptions {
					untracked: true,
					service_tier: Some("fast".into()),
					..Default::default()
				},
			)
			.await
			.unwrap();
		assert_eq!(response.usage.cost_usd, expected);
	}
}

/// Unknown models, tiers, actual usage and hosted-tool fees must keep complete costs unknown.
#[test]
fn configured_pricing_preserves_unknown_dimensions() {
	let mut catalog = PricingCatalog::new("test-v1", "synthetic fixture rates").unwrap();
	let mut price = ModelPrice::new(2.0, Some(0.5), Some(4.0));
	price.cache_write_multiplier = Some(1.25);
	price.long_context_threshold = Some(500_000);
	price.long_context_input_multiplier = Some(2.0);
	price.long_context_output_multiplier = Some(1.5);
	price.tier_multipliers.insert("fast".into(), 2.0);
	catalog.insert("fixture", "model", price).unwrap();
	let mut usage = TokenUsage {
		input_tokens: Some(1_000_000),
		output_tokens: Some(1_000_000),
		cached_tokens: Some(200_000),
		cache_write_tokens: Some(100_000),
		service_tier_reported: true,
		service_tier: Some("fast".into()),
		..TokenUsage::default()
	};
	assert_eq!(
		catalog
			.cost("fixture", "model-2026-11-10", &usage, false)
			.cost_usd,
		Some(19.0)
	);
	assert_eq!(
		catalog.cost("fixture", "unknown", &usage, false).cost_usd,
		None
	);
	usage.service_tier = None;
	assert_eq!(
		catalog.cost("fixture", "model", &usage, false).cost_usd,
		None
	);
	usage.service_tier = Some("fast".into());
	usage.hosted_tools.insert("search_call".into(), 1);
	let partially_priced = catalog.cost("fixture", "model", &usage, false);
	assert_eq!(partially_priced.cost_usd, None);
	assert_eq!(partially_priced.known_cost_usd, 19.0);
	catalog
		.insert_hosted_tool("fixture", "search_call", 0.01)
		.unwrap();
	assert_eq!(
		catalog.cost("fixture", "model", &usage, false).cost_usd,
		Some(19.01)
	);
	usage.input_tokens = None;
	let partially_priced = catalog.cost("fixture", "model", &usage, false);
	assert_eq!(partially_priced.cost_usd, None);
	assert_eq!(partially_priced.known_cost_usd, 0.01);
}
/// Input-only prices permit absent output counts and reject malformed catalog rates.
#[test]
fn input_only_models_and_invalid_prices_are_explicit() {
	let mut catalog = PricingCatalog::new("test-v1", "fixture").unwrap();
	catalog
		.insert("fixture", "embedding", ModelPrice::new(0.02, None, None))
		.unwrap();
	assert_eq!(
		catalog
			.cost(
				"fixture",
				"embedding",
				&TokenUsage {
					input_tokens: Some(1_000_000),
					..TokenUsage::default()
				},
				false
			)
			.cost_usd,
		Some(0.02)
	);
	assert!(catalog
		.insert("fixture", "invalid", ModelPrice::new(f64::NAN, None, None))
		.is_err());
}
/// Provider-billed intermediary cost is authoritative and never inferred from OpenAI model rates.
#[test]
fn reported_provider_costs_require_supported_authoritative_fields() {
	assert_eq!(
		pricing::reported_cost("openrouter", &json!({"usage":{"cost":"0.123456789"}})),
		Some(0.12345679)
	);
	assert_eq!(
		pricing::reported_cost("xai", &json!({"usage":{"cost_in_usd_ticks":1234567890u64}})),
		Some(0.12345679)
	);
	assert_eq!(
		pricing::reported_cost("groq", &json!({"usage":{"cost":1}})),
		None
	);
	assert_eq!(
		pricing::reported_cost("openrouter", &json!({"usage":{"cost":-1}})),
		None
	);
	let catalog = PricingCatalog::new("test-v1", "fixture").unwrap();
	assert_eq!(
		catalog
			.cost(
				"openrouter",
				"unregistered",
				&TokenUsage {
					provider_reported_cost_usd: Some(0.25),
					..TokenUsage::default()
				},
				false
			)
			.cost_usd,
		Some(0.25)
	);
}
/// Image costs require every paid modality rather than applying a generic text-model price.
#[test]
fn image_pricing_requires_modality_complete_usage() {
	let mut catalog = PricingCatalog::new("test-v1", "fixture").unwrap();
	catalog
		.insert_image(
			"fixture",
			"image",
			ImagePrice {
				text_input_usd_per_million: 2.0,
				cached_text_usd_per_million: Some(0.5),
				image_input_usd_per_million: 4.0,
				cached_image_usd_per_million: Some(1.0),
				image_output_usd_per_million: 8.0,
			},
		)
		.unwrap();
	assert_eq!(
		catalog
			.cost("fixture", "image", &TokenUsage::default(), true)
			.cost_usd,
		None
	);
	assert_eq!(
		catalog
			.cost(
				"fixture",
				"image",
				&TokenUsage {
					input_text_tokens: Some(1_000_000),
					input_image_tokens: Some(1_000_000),
					output_image_tokens: Some(1_000_000),
					..TokenUsage::default()
				},
				true
			)
			.cost_usd,
		Some(14.0)
	);
}
