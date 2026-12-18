//! Explicit versioned prices, authoritative provider costs and unknown-preserving run summaries.

use super::store::{persistence, serialization};
use super::*;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// Token prices and request-specific adjustments from a pinned or app-owned catalog.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelPrice {
	#[serde(alias = "inputUSDPer1M")]
	pub input_usd_per_million: f64,
	#[serde(alias = "cachedInputUSDPer1M")]
	pub cached_input_usd_per_million: Option<f64>,
	#[serde(alias = "outputUSDPer1M")]
	pub output_usd_per_million: Option<f64>,
	#[serde(default, alias = "serviceTierMultipliers")]
	pub tier_multipliers: BTreeMap<String, f64>,
	#[serde(default, alias = "serviceTierMultiplierChanges")]
	pub tier_changes: BTreeMap<String, TierPriceChange>,
	#[serde(alias = "cacheWriteInputMultiplier")]
	pub cache_write_multiplier: Option<f64>,
	#[serde(alias = "cacheWrite12hInputMultiplier")]
	pub cache_write_12h_multiplier: Option<f64>,
	#[serde(alias = "longContextInputTokenThreshold")]
	pub long_context_threshold: Option<u64>,
	#[serde(alias = "longContextInputMultiplier")]
	pub long_context_input_multiplier: Option<f64>,
	#[serde(alias = "longContextOutputMultiplier")]
	pub long_context_output_multiplier: Option<f64>,
}

/// Replaces a tier multiplier from an inclusive RFC 3339 effective instant.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TierPriceChange {
	#[serde(alias = "effectiveAt")]
	pub effective_at: String,
	pub multiplier: f64,
}

impl ModelPrice {
	/// Configures ordinary text pricing with optional explicit cache discounts and output rates.
	pub fn new(input: f64, cached: Option<f64>, output: Option<f64>) -> Self {
		Self {
			input_usd_per_million: input,
			cached_input_usd_per_million: cached,
			output_usd_per_million: output,
			tier_multipliers: BTreeMap::new(),
			tier_changes: BTreeMap::new(),
			cache_write_multiplier: None,
			cache_write_12h_multiplier: None,
			long_context_threshold: None,
			long_context_input_multiplier: None,
			long_context_output_multiplier: None,
		}
	}
	/// Validates all supplied rates before they can be persisted as historical costs.
	fn validate(&self) -> Result<(), AiError> {
		if std::iter::once(self.input_usd_per_million)
			.chain(
				[
					self.cached_input_usd_per_million,
					self.output_usd_per_million,
					self.cache_write_multiplier,
					self.cache_write_12h_multiplier,
					self.long_context_input_multiplier,
					self.long_context_output_multiplier,
				]
				.into_iter()
				.flatten(),
			)
			.chain(self.tier_multipliers.values().copied())
			.chain(self.tier_changes.values().map(|change| change.multiplier))
			.any(|rate| !rate.is_finite() || rate < 0.0)
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI pricing requires finite nonnegative configured rates",
			));
		}
		for change in self.tier_changes.values() {
			DateTime::parse_from_rfc3339(&change.effective_at).map_err(|_| {
				AiError::new(ErrorKind::Configuration, "AI tier price change requires a valid effective time")
			})?;
		}
		Ok(())
	}
	/// Applies per-request tier, cache-write and long-context semantics to actual reported usage only.
	fn calculate(&self, usage: &TokenUsage, as_of: DateTime<Utc>) -> Option<f64> {
		let input = usage.input_tokens?;
		let output = match self.output_usd_per_million {
			Some(_) => usage.output_tokens?,
			None => usage.output_tokens.unwrap_or(0),
		};
		if input.checked_add(output)? == 0 {
			return None;
		}
		let tier = if usage.service_tier_reported {
			usage.service_tier.as_deref()?
		} else {
			"default"
		};
		let tier_multiplier = self.tier_multiplier(tier, as_of)?;
		let cached = usage.cached_tokens.unwrap_or(0).min(input);
		let written = usage.cache_write_tokens.unwrap_or(0).min(input - cached);
		let written_12h = usage.cache_write_12h_tokens.unwrap_or(0);
		if written_12h > written
			|| (written > 0 && self.cache_write_multiplier.is_none())
			|| (written_12h > 0 && self.cache_write_12h_multiplier.is_none())
		{
			return None;
		}
		let long = self
			.long_context_threshold
			.is_some_and(|threshold| input > threshold);
		let input_multiplier = if long {
			self.long_context_input_multiplier.unwrap_or(1.0)
		} else {
			1.0
		};
		let output_multiplier = if long {
			self.long_context_output_multiplier.unwrap_or(1.0)
		} else {
			1.0
		};
		let input_rate = self.input_usd_per_million * input_multiplier;
		let cached_rate = self.cached_input_usd_per_million
			.unwrap_or(self.input_usd_per_million) * input_multiplier;
		let written_rate = input_rate * self.cache_write_multiplier.unwrap_or(1.0);
		let written_12h_rate = input_rate * self.cache_write_12h_multiplier.unwrap_or(1.0);
		let output_rate = self.output_usd_per_million.unwrap_or(0.0) * output_multiplier;
		let cost = (input - cached - written) as f64 * input_rate
			+ cached as f64 * cached_rate
			+ (written - written_12h) as f64 * written_rate
			+ written_12h as f64 * written_12h_rate
			+ output as f64 * output_rate;
		round_cost(cost * tier_multiplier / 1_000_000.0)
	}

	/// Resolves a scheduled adjustment without treating an unknown tier as Standard.
	fn tier_multiplier(&self, tier: &str, as_of: DateTime<Utc>) -> Option<f64> {
		if tier == "default" {
			return Some(1.0);
		}
		if let Some(change) = self.tier_changes.get(tier) {
			let effective_at = DateTime::parse_from_rfc3339(&change.effective_at).ok()?;
			if as_of >= effective_at {
				return Some(change.multiplier);
			}
		}
		self.tier_multipliers.get(tier).copied()
	}
}
/// Modality-aware image rates, separately configured from ordinary text token prices.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImagePrice {
	#[serde(alias = "textInputUSDPer1M")]
	pub text_input_usd_per_million: f64,
	#[serde(alias = "cachedTextInputUSDPer1M")]
	pub cached_text_usd_per_million: Option<f64>,
	#[serde(alias = "imageInputUSDPer1M")]
	pub image_input_usd_per_million: f64,
	#[serde(alias = "cachedImageInputUSDPer1M")]
	pub cached_image_usd_per_million: Option<f64>,
	#[serde(alias = "imageOutputUSDPer1M")]
	pub image_output_usd_per_million: f64,
}
impl ImagePrice {
	/// Refuses missing modality usage rather than pricing a complete image from text tokens alone.
	fn calculate(&self, usage: &TokenUsage) -> Option<f64> {
		let text = usage.input_text_tokens?;
		let image = usage.input_image_tokens?;
		let output = usage.output_image_tokens?;
		let cached_text = usage.cached_text_tokens.unwrap_or(0).min(text);
		let cached_image = usage.cached_image_tokens.unwrap_or(0).min(image);
		round_cost(
			((text - cached_text) as f64 * self.text_input_usd_per_million
				+ cached_text as f64
					* self
						.cached_text_usd_per_million
						.unwrap_or(self.text_input_usd_per_million)
				+ (image - cached_image) as f64 * self.image_input_usd_per_million
				+ cached_image as f64
					* self
						.cached_image_usd_per_million
						.unwrap_or(self.image_input_usd_per_million)
				+ output as f64 * self.image_output_usd_per_million)
				/ 1_000_000.0,
		)
	}
}
/// Version/source identify the historical configured table; changing it never recalculates saved rows.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PricingCatalog {
	pub version: String,
	pub source: String,
	models: BTreeMap<String, ModelPrice>,
	images: BTreeMap<String, ImagePrice>,
	hosted_tools: BTreeMap<String, f64>,
}

#[derive(Deserialize)]
struct PinnedPricing {
	version: String,
	source: String,
	models: BTreeMap<String, ModelPrice>,
	images: BTreeMap<String, ImagePrice>,
	#[serde(rename = "hostedTools")]
	hosted_tools: BTreeMap<String, f64>,
}

static PINNED_OPENAI: LazyLock<Arc<PricingCatalog>> = LazyLock::new(|| {
	let snapshot: PinnedPricing = serde_json::from_str(include_str!("pinned-pricing.json"))
		.expect("embedded db3 AI pricing is valid JSON");
	let mut catalog = PricingCatalog::new(snapshot.version, snapshot.source)
		.expect("embedded db3 AI pricing has a version and source");
	for (model, price) in snapshot.models {
		catalog.insert("openai", &model, price).expect("embedded db3 model price is valid");
	}
	for (model, price) in snapshot.images {
		catalog.insert_image("openai", &model, price).expect("embedded db3 image price is valid");
	}
	for (tool, rate) in snapshot.hosted_tools {
		catalog.insert_hosted_tool("openai", &tool, rate).expect("embedded db3 hosted-tool price is valid");
	}
	Arc::new(catalog)
});

impl PricingCatalog {
	/// Returns the packaged OpenAI rates generated from the pinned TypeScript edition.
	pub fn pinned_openai() -> Arc<Self> {
		Arc::clone(&PINNED_OPENAI)
	}

	/// Starts an empty explicit catalog; unknown models remain unpriced.
	pub fn new(version: impl Into<String>, source: impl Into<String>) -> Result<Self, AiError> {
		let version = version.into();
		let source = source.into();
		if version.trim().is_empty() || source.trim().is_empty() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI pricing requires an explicit version and source",
			));
		}
		Ok(Self {
			version,
			source,
			models: BTreeMap::new(),
			images: BTreeMap::new(),
			hosted_tools: BTreeMap::new(),
		})
	}
	/// Registers only the chosen provider/model price, avoiding cross-provider assumptions.
	pub fn insert(
		&mut self,
		provider: &str,
		model: &str,
		price: ModelPrice,
	) -> Result<(), AiError> {
		price.validate()?;
		self.models.insert(format!("{provider}:{model}"), price);
		Ok(())
	}
	/// Registers independently verified image-modality rates.
	pub fn insert_image(
		&mut self,
		provider: &str,
		model: &str,
		price: ImagePrice,
	) -> Result<(), AiError> {
		if [
			Some(price.text_input_usd_per_million),
			price.cached_text_usd_per_million,
			Some(price.image_input_usd_per_million),
			price.cached_image_usd_per_million,
			Some(price.image_output_usd_per_million),
		]
		.into_iter()
		.flatten()
		.any(|rate| !rate.is_finite() || rate < 0.0)
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI image pricing rates are invalid",
			));
		}
		self.images.insert(format!("{provider}:{model}"), price);
		Ok(())
	}
	/// Registers a hosted-tool per-call fee; unregistered tools keep the overall cost unknown.
	pub fn insert_hosted_tool(
		&mut self,
		provider: &str,
		tool: &str,
		usd_per_call: f64,
	) -> Result<(), AiError> {
		if !usd_per_call.is_finite() || usd_per_call < 0.0 {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI hosted-tool rate is invalid",
			));
		}
		self.hosted_tools
			.insert(format!("{provider}:{tool}"), usd_per_call);
		Ok(())
	}
	/// Resolves an exact or canonically dated model rate without assuming another provider's prices.
	pub fn model_price(&self,provider:&str,model:&str)->Option<&ModelPrice> {
		self.models.get(&format!("{provider}:{model}")).or_else(|| {
			let normalized = canonical_model(model);
			let alias = if provider == "openai" && normalized == "gpt-5.6" { "gpt-5.6-sol" } else { normalized };
			self.models.get(&format!("{provider}:{alias}"))
		})
	}
	/// Resolves the independently configured image-modality rate using the same dated-model policy.
	pub fn image_price(&self,provider:&str,model:&str)->Option<&ImagePrice> {
		self.images.get(&format!("{provider}:{model}")).or_else(||self.images.get(&format!("{provider}:{}",canonical_model(model))))
	}
	/// Calculates configured actual-usage cost while retaining the known hosted-tool subtotal separately.
	pub fn cost(
		&self,
		provider: &str,
		model: &str,
		usage: &TokenUsage,
		image: bool,
	) -> CostEstimate {
		self.cost_at(provider, model, usage, image, Utc::now())
	}

	/// Calculates against an explicit pricing instant for deterministic verification and reconciliation.
	pub fn cost_at(
		&self,
		provider: &str,
		model: &str,
		usage: &TokenUsage,
		image: bool,
		as_of: DateTime<Utc>,
	) -> CostEstimate {
		if let Some(cost) = usage.provider_reported_cost_usd.and_then(round_cost) {
			return CostEstimate {
				cost_usd: Some(cost),
				known_cost_usd: cost,
				known_hosted_tool_cost_usd: 0.0,
				unpriced_hosted_tools: BTreeMap::new(),
				source: Some("provider_reported".into()),
			};
		}
		let token_cost = if image {
			self.image_price(provider,model)
				.and_then(|price| price.calculate(usage))
		} else {
			self.model_price(provider,model)
				.and_then(|price| price.calculate(usage, as_of))
		};
		let mut hosted = 0.0;
		let mut unknown = BTreeMap::new();
		for (tool, count) in &usage.hosted_tools {
			if *count == 0 {
				continue;
			}
			if let Some(rate) = self.hosted_tools.get(&format!("{provider}:{tool}")) {
				hosted += *count as f64 * rate;
			} else {
				unknown.insert(tool.clone(), *count);
			}
		}
		let cost = if unknown.is_empty() {
			token_cost.and_then(|cost| round_cost(cost + hosted))
		} else {
			None
		};
		CostEstimate {
			cost_usd: cost,
			known_cost_usd: round_cost(token_cost.unwrap_or(0.0) + hosted).unwrap_or(0.0),
			known_hosted_tool_cost_usd: round_cost(hosted).unwrap_or(0.0),
			unpriced_hosted_tools: unknown,
			source: cost.map(|_| format!("catalog:{}", self.version)),
		}
	}
}
/// Complete cost remains nullable even when a hosted-tool subtotal is safely known.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CostEstimate {
	pub cost_usd: Option<f64>,
	/// Measured model and hosted-tool charges with a determinable rate.
	#[serde(default)]
	pub known_cost_usd: f64,
	pub known_hosted_tool_cost_usd: f64,
	pub unpriced_hosted_tools: BTreeMap<String, u64>,
	pub source: Option<String>,
}
/// Actual request-tree cost summary; known subtotal is distinct from a complete total.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunCostSummary {
	pub root_request_id: String,
	pub request_count: usize,
	pub provider_request_count: usize,
	pub input_tokens: Option<u64>,
	pub output_tokens: Option<u64>,
	pub total_tokens: Option<u64>,
	pub known_cost_usd: f64,
	pub complete_cost_usd: Option<f64>,
	pub unpriced_request_count: usize,
}

/// Measured subtotals alongside the original complete-or-unknown cost summary.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunUsageSummary {
	/// Cost completeness and fully reported token totals.
	pub cost: RunCostSummary,
	pub known_input_tokens: u64,
	pub known_output_tokens: u64,
	pub known_total_tokens: u64,
	pub known_cached_tokens: u64,
	pub known_reasoning_tokens: u64,
	pub known_cache_write_tokens: u64,
}
impl AiStore {
	/// Summarizes recursively linked actual provider rows without counting aggregate roots twice.
	pub async fn run_cost_summary(
		&self,
		id: &str,
		context: &CallContext,
	) -> Result<RunCostSummary, AiError> {
		Ok(self.run_usage_summary(id, context).await?.cost)
	}

	/// Includes observed token subtotals even when some calls lack measurements.
	pub async fn run_usage_summary(
		&self,
		id: &str,
		context: &CallContext,
	) -> Result<RunUsageSummary, AiError> {
		self.request(id, context).await?;
		let rows=sqlx::query("WITH RECURSIVE lineage AS (SELECT id,parent_request_id,user_id,scope_id,operation,status,response FROM db3_ai_requests WHERE id=? UNION ALL SELECT r.id,r.parent_request_id,r.user_id,r.scope_id,r.operation,r.status,r.response FROM db3_ai_requests r JOIN lineage l ON r.parent_request_id=l.id) SELECT * FROM lineage").bind(id).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let count = rows.len();
		let mut usages = vec![];
		let mut known = 0.0;
		let mut unpriced = 0;
		let mut provider_count = 0;
		let has_attempts = rows.iter().any(|row| {
			row.try_get::<String, _>("operation")
				.is_ok_and(|operation| operation.starts_with("provider.attempt:"))
		});
		for row in rows {
			if row
				.try_get::<Option<String>, _>("user_id")
				.map_err(persistence)?
				!= context.user
				|| row
					.try_get::<Option<String>, _>("scope_id")
					.map_err(persistence)?
					!= context.scope
			{
				return Err(AiError::new(
					ErrorKind::Ownership,
					"AI request tree is unavailable",
				));
			}
			let operation: String = row.try_get("operation").map_err(persistence)?;
			let status: String = row.try_get("status").map_err(persistence)?;
			let actual = operation.starts_with("provider.attempt:")
				|| operation.starts_with("embedding")
				|| operation.starts_with("image")
				|| (!has_attempts && !matches!(operation.as_str(), "agents.run" | "agents.queue"));
			if !actual || status == "denied" {
				continue;
			}
			provider_count += 1;
			let response = row
				.try_get::<Option<String>, _>("response")
				.map_err(persistence)?
				.map(|value| serde_json::from_str::<ProviderResponse>(&value))
				.transpose()
				.map_err(serialization)?;
			if let Some(response) = response {
				known += response.usage.known_cost_usd.or(response.usage.cost_usd).unwrap_or(0.0);
				if response.usage.cost_usd.is_none() {
					unpriced += 1;
				}
				usages.push(response.usage);
			} else {
				unpriced += 1;
				usages.push(TokenUsage::default());
			}
		}
		let usage = super::store::aggregate_usage(&usages);
		let known_tokens = |field: fn(&TokenUsage) -> Option<u64>| {
			usages.iter().filter_map(field).fold(0_u64, u64::saturating_add)
		};
		let known = round_cost(known).unwrap_or(0.0);
		Ok(RunUsageSummary {
			cost: RunCostSummary {
				root_request_id: id.into(),
				request_count: count,
				provider_request_count: provider_count,
				input_tokens: usage.input_tokens,
				output_tokens: usage.output_tokens,
				total_tokens: usage.total_tokens,
				known_cost_usd: known,
				complete_cost_usd: if unpriced == 0 && provider_count > 0 {
					Some(known)
				} else {
					None
				},
				unpriced_request_count: unpriced,
			},
			known_input_tokens: known_tokens(|item| item.input_tokens),
			known_output_tokens: known_tokens(|item| item.output_tokens),
			known_total_tokens: known_tokens(|item| item.total_tokens),
			known_cached_tokens: known_tokens(|item| item.cached_tokens),
			known_reasoning_tokens: known_tokens(|item| item.reasoning_tokens),
			known_cache_write_tokens: known_tokens(|item| item.cache_write_tokens),
		})
	}
}
/// Parses only supported authoritative provider billing fields, without substituting local estimates.
pub(crate) fn reported_cost(provider: &str, payload: &Value) -> Option<f64> {
	let value = match provider {
		"openrouter" => payload.pointer("/usage/cost"),
		"xai" => payload.pointer("/usage/cost_in_usd_ticks"),
		_ => None,
	}?;
	let value = value
		.as_f64()
		.or_else(|| value.as_str()?.trim().parse::<f64>().ok())?;
	round_cost(if provider == "xai" {
		value / 10_000_000_000.0
	} else {
		value
	})
}
/// Removes a dated model suffix safely without guessing prices for an unrelated model family.
fn canonical_model(model: &str) -> &str {
	let Some(suffix) = model.get(model.len().saturating_sub(11)..) else {
		return model;
	};
	if suffix.len() == 11
		&& suffix.as_bytes()[0] == b'-'
		&& suffix.as_bytes()[5] == b'-'
		&& suffix.as_bytes()[8] == b'-'
		&& suffix
			.bytes()
			.enumerate()
			.all(|(index, byte)| matches!(index, 0 | 5 | 8) || byte.is_ascii_digit())
	{
		&model[..model.len() - 11]
	} else {
		model
	}
}
/// Matches db3's eight-decimal historical request-cost precision and rejects invalid totals.
pub(super) fn round_cost(value: f64) -> Option<f64> {
	if value.is_finite() && value >= 0.0 {
		let result = (value * 100_000_000.0).round() / 100_000_000.0;
		result.is_finite().then_some(result)
	} else {
		None
	}
}
