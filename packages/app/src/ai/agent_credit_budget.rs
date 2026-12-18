//! Credit holds at the managed HTTP transport for a durable agent root.

use std::sync::Arc;

use chrono::{Duration, Utc};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::{
	AiError, AiFuture, AiStore, CallContext, ErrorKind, HttpBudgetHold, HttpBudgetInput,
	HttpBudgetReservation, HttpBudgetResult, HttpProviderBudget, PricingCatalog, TokenUsage,
};
use crate::billing::{BillingError, CreditHold, Credits, Wallet};

/// Identifies a provider call refused by a run's prepaid wallet.
pub const RUN_CREDITS_EXHAUSTED_CODE: &str = "credits_exhausted";

/// Identifies a provider call refused by the credit limit for its run.
pub const RUN_CREDIT_LIMIT_CODE: &str = super::ALLOWANCE_EXCEEDED_CODE;

const DEFAULT_OUTPUT_TOKENS: u64 = 16_384;
const MINIMUM_OUTPUT_TOKENS: u64 = 256;

tokio::task_local! {
	pub(super) static AGENT_CREDIT_BUDGET: Arc<AgentCreditBudget>;
}

#[derive(Default)]
struct ActiveUsage {
	pending_usd: f64,
	unknown_usd: f64,
}

pub(super) struct AgentCreditBudget {
	credits: Arc<Credits>,
	wallet: Wallet,
	max_per_run: u32,
	store: Arc<AiStore>,
	root: String,
	context: CallContext,
	usage: Arc<Mutex<ActiveUsage>>,
}

impl AgentCreditBudget {
	/// Binds the owner's wallet and durable usage to this execution attempt.
	pub(super) fn new(
		credits: Arc<Credits>,
		wallet: Wallet,
		max_per_run: u32,
		store: Arc<AiStore>,
		root: String,
		context: CallContext,
	) -> Self {
		Self {
			credits,
			wallet,
			max_per_run,
			store,
			root,
			context,
			usage: Arc::default(),
		}
	}
}

impl HttpProviderBudget for AgentCreditBudget {
	/// Prices the prepared call and replaces the root's credit hold before dispatch.
	fn reserve<'a>(
		&'a self,
		input: HttpBudgetInput<'a>,
	) -> AiFuture<'a, Option<HttpBudgetReservation>> {
		Box::pin(async move {
			if input.context.user != self.context.user || input.context.scope != self.context.scope
			{
				return Err(AiError::new(
					ErrorKind::Ownership,
					"AI request lineage is unavailable",
				));
			}
			let (field, text) = output_field(input.request, input.endpoint);
			let requested = input
				.request
				.get(field)
				.and_then(Value::as_u64)
				.filter(|value| *value > 0);
			let mut output = requested.unwrap_or(DEFAULT_OUTPUT_TOKENS);
			let input_tokens = input.request.to_string().encode_utf16().count().div_ceil(4) as u64;
			let tier = input.request.get("service_tier").and_then(Value::as_str);
			let now = Utc::now();
			let prices = PricingCatalog::pinned_openai();
			let quote = |output_tokens| {
				prices
					.cost_at(
						"openai",
						input.model,
						&TokenUsage {
							input_tokens: Some(input_tokens),
							output_tokens: Some(output_tokens),
							service_tier: tier.map(str::to_owned),
							..TokenUsage::default()
						},
						false,
						now,
					)
					.known_cost_usd
			};
			let to_credits = |usd| {
				self.credits
					.for_cost(&self.wallet.bucket, usd * 100.0)
					.map_err(|error| AiError::new(ErrorKind::Configuration, error.to_string()))
			};

			let mut active = self.usage.lock().await;
			let saved = self
				.store
				.run_cost_summary(&self.root, &self.context)
				.await?
				.known_cost_usd;
			let spent = to_credits(saved + active.pending_usd + active.unknown_usd)?;
			let mut worst_usd = quote(output);
			let mut cost = to_credits(worst_usd)?;
			if self.max_per_run != 0 {
				let room = self.max_per_run.saturating_sub(spent);
				if room == 0 {
					return Err(limit_reached());
				}
				while output > MINIMUM_OUTPUT_TOKENS && cost > room {
					output = (output / 2).max(MINIMUM_OUTPUT_TOKENS);
					worst_usd = quote(output);
					cost = to_credits(worst_usd)?;
				}
				if cost > room {
					return Err(limit_reached());
				}
			}
			let request = if text && requested != Some(output) {
				let mut body = input.request.clone();
				body[field] = json!(output);
				Some(body)
			} else {
				None
			};
			let credits = spent.checked_add(cost).ok_or_else(limit_reached)?.max(1);
			let hold = CreditHold {
				key: format!("ai-run:{}", self.root),
				credits,
				until: now + Duration::hours(1),
			};
			self.credits
				.hold(&self.wallet, &hold)
				.await
				.map_err(|error| match error {
					BillingError::CreditsExhausted | BillingError::CreditTopUpStarted => {
						refusal(RUN_CREDITS_EXHAUSTED_CODE, "Not enough AI credits.")
					}
					_ => AiError::new(
						ErrorKind::Persistence,
						"queued AI credit reservation is pending",
					),
				})?;
			active.pending_usd += worst_usd;
			Ok(Some(HttpBudgetReservation {
				request,
				deadline: None,
				hold: Arc::new(QueuedCreditCall {
					usage: Arc::clone(&self.usage),
					worst_usd,
				}),
			}))
		})
	}
}

struct QueuedCreditCall {
	usage: Arc<Mutex<ActiveUsage>>,
	worst_usd: f64,
}

impl HttpBudgetHold for QueuedCreditCall {
	/// Retains the quote for a dispatched call whose usage never arrived.
	fn settle<'a>(&'a self, result: HttpBudgetResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			let mut usage = self.usage.lock().await;
			usage.pending_usd = (usage.pending_usd - self.worst_usd).max(0.0);
			let observed = result
				.payload
				.as_ref()
				.and_then(|body| body.get("usage"))
				.is_some_and(Value::is_object);
			if !result.before_dispatch && (result.status.is_none() || result.uncertain) && !observed
			{
				usage.unknown_usd += self.worst_usd;
			}
			Ok(())
		})
	}
}

/// Chooses the output token field already used by the selected wire adapter.
fn output_field(request: &Value, endpoint: &str) -> (&'static str, bool) {
	if request.get("messages").is_some() {
		if request.get("max_completion_tokens").is_none() && request.get("max_tokens").is_some() {
			return ("max_tokens", true);
		}
		return ("max_completion_tokens", true);
	}
	("max_output_tokens", endpoint.ends_with("/responses"))
}

/// Creates the stable terminal refusal for a per-run cap.
fn limit_reached() -> AiError {
	refusal(
		RUN_CREDIT_LIMIT_CODE,
		"This AI run reached its credit limit.",
	)
}

/// Preserves a local refusal through the transport without provider data.
fn refusal(code: &str, message: &str) -> AiError {
	let mut error = AiError::new(ErrorKind::Request, message);
	error.code = Some(code.into());
	error
}
