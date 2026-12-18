//! Runs trusted Notes billing operations with a simulator or a configured Stripe adapter.

use std::{future::Future, pin::Pin, sync::Mutex};

use chrono::{DateTime, Utc};
use db3_app::{
	billing::{
		BillingError, CardSetupOptions, CardSummary, InvoiceAdjustment, InvoiceCharge,
		InvoicePayment, InvoiceProvider, Invoicing, PackCheckoutOptions, PackPurchaseOptions,
		Period, PlanCheckoutOptions, PlanSelection, Pricing, StripeApi, Usage, Wallet,
	},
	db::Database,
};
use db3_demo::{notes_stripe_api, plan_started_file, with_plan_started_file, DemoResult};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};

const HELP: &str = "notes:invoices INPUT_JSON (DB3_NOTES_INVOICE_SIMULATION=1 or DB3_NOTES_INVOICE_PROVIDER=stripe)";

/// Trusted application inputs for the Notes billing console.
#[derive(Deserialize)]
#[serde(
	tag = "action",
	rename_all = "lowercase",
	rename_all_fields = "camelCase"
)]
enum InvoiceInput {
	Plan {
		owner: String,
	},
	#[serde(rename = "set-plan")]
	SetPlan {
		owner: String,
		#[serde(deserialize_with = "present_plan")]
		plan: Option<String>,
		bill_from: Option<DateTime<Utc>>,
		at: DateTime<Utc>,
	},
	#[serde(rename = "plan-checkout")]
	PlanCheckout {
		owner: String,
		plan: String,
		name: String,
		email: String,
		return_url: String,
		at: DateTime<Utc>,
	},
	#[serde(rename = "pack-buy")]
	PackBuy {
		owner: String,
		at: DateTime<Utc>,
		bucket: String,
		pack: String,
		wallet: Option<String>,
		key: Option<String>,
		payment: Option<InvoicePayment>,
		#[serde(default)]
		drop_response: bool,
	},
	#[serde(rename = "pack-checkout")]
	PackCheckout {
		owner: String,
		name: String,
		email: String,
		return_url: String,
		at: DateTime<Utc>,
		bucket: String,
		pack: String,
		wallet: Option<String>,
	},
	#[serde(rename = "credit-purchases")]
	CreditPurchases {
		owner: String,
	},
	#[serde(rename = "card-setup")]
	CardSetup {
		owner: String,
		name: String,
		email: String,
		return_url: String,
		at: DateTime<Utc>,
	},
	Portal {
		owner: String,
		return_url: String,
	},
	Configure {
		owner: String,
		at: DateTime<Utc>,
		saved_card: Option<bool>,
		complimentary: Option<bool>,
	},
	Close {
		start: DateTime<Utc>,
		end: DateTime<Utc>,
		at: DateTime<Utc>,
		payment: Option<InvoicePayment>,
		#[serde(default)]
		drop_response: bool,
	},
	History {
		owner: String,
	},
	Event {
		owner: String,
		at: DateTime<Utc>,
		payment: InvoicePayment,
	},
	Account {
		owner: String,
		at: DateTime<Utc>,
	},
	Spend {
		owner: String,
		at: DateTime<Utc>,
		monthly: i64,
	},
	Limit {
		owner: String,
		at: DateTime<Utc>,
		limit: Option<u64>,
	},
	Adjust {
		owner: String,
		provider_id: String,
		adjustment: InvoiceAdjustment,
	},
	#[serde(rename = "replay-webhook")]
	ReplayWebhook {
		event_id: String,
		at: DateTime<Utc>,
	},
}

/// Accepts a plan key or explicit null, requiring the caller to send the field.
fn present_plan<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
	Option::deserialize(input)
}

/// A single-command adapter returning only synthetic outcomes.
#[derive(Default)]
struct NotesInvoiceProvider {
	calls: Mutex<Vec<InvoiceCharge>>,
	payment: Option<InvoicePayment>,
	drop_response: bool,
}

impl InvoiceProvider for NotesInvoiceProvider {
	/// Records the frozen billable inputs and supplies the scripted outcome.
	fn charge_invoice(
		&self,
		mut input: InvoiceCharge,
	) -> Pin<Box<dyn Future<Output = Result<InvoicePayment, BillingError>> + Send + '_>> {
		Box::pin(async move {
			if self.drop_response {
				return Err(BillingError::Invalid(format!(
					"simulated lost invoice response for {}",
					input.idempotency_key
				)));
			}
			input.provider_id = None;
			input.draft_binding = None;
			self.calls.lock().expect("invoice calls lock").push(input);
			let payment = self.payment.as_ref().ok_or_else(|| {
				BillingError::Invalid("supply a simulated Notes invoice payment".into())
			})?;
			Ok(InvoicePayment {
				provider_id: payment.provider_id.clone(),
				status: payment.status,
				pay_url: payment.pay_url.clone(),
			})
		})
	}
}

/// Opens the Notes database under the normal console role and prints one JSON result.
pub(super) fn run() -> DemoResult {
	let args: Vec<_> = std::env::args().skip(1).collect();
	if args.get(1).is_some_and(|flag| flag == "--help") {
		println!("{HELP}");
		return Ok(());
	}
	let simulate = std::env::var("DB3_NOTES_INVOICE_SIMULATION").as_deref() == Ok("1");
	let stripe = std::env::var("DB3_NOTES_INVOICE_PROVIDER").as_deref() == Ok("stripe");
	if args.len() != 2 || simulate == stripe {
		return Err(HELP.into());
	}
	let input = serde_json::from_slice(&std::fs::read(&args[1])?)?;
	let provider = notes_stripe_api()?;
	let pricing = Pricing::parse(&std::fs::read("db3/billing.json")?)?;
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let output = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let database = Database::connect(&url, 2).await?;
			let usage = Usage::new(database.clone(), pricing);
			let result = execute(&usage, provider.as_ref(), input).await;
			database.close().await;
			result
		})?;
	println!("{output}");
	Ok(())
}

/// Runs one invoice operation and restricts synthetic provider effects to the simulator.
async fn execute(
	usage: &Usage,
	stripe: Option<&StripeApi>,
	input: InvoiceInput,
) -> DemoResult<Value> {
	let service = Invoicing::new(
		usage,
		stripe.map(|provider| provider as &dyn InvoiceProvider),
	);
	match input {
		InvoiceInput::Plan { owner } => return Ok(json!({ "plan": service.plan(&owner).await? })),
		InvoiceInput::SetPlan {
			owner,
			plan,
			bill_from,
			at,
		} => {
			service
				.set_plan(
					PlanSelection {
						owner_id: &owner,
						plan: plan.as_deref(),
						bill_from,
					},
					at,
				)
				.await?;
			return Ok(json!({ "plan": service.plan(&owner).await? }));
		}
		InvoiceInput::PlanCheckout {
			owner,
			plan,
			name,
			email,
			return_url,
			at,
		} => {
			let url = service
				.plan_checkout_url(
					PlanCheckoutOptions {
						customer: CardSetupOptions {
							owner_id: &owner,
							name: &name,
							email: &email,
							return_url: &return_url,
						},
						plan: &plan,
					},
					at,
				)
				.await?;
			return Ok(json!({ "url": url }));
		}
		InvoiceInput::PackBuy {
			owner,
			at,
			bucket,
			pack,
			wallet,
			key,
			payment,
			drop_response,
		} => {
			if stripe.is_some() && (payment.is_some() || drop_response) {
				return Err("synthetic billing outcomes require Notes simulation mode".into());
			}
			let simulator = NotesInvoiceProvider {
				payment,
				drop_response,
				..Default::default()
			};
			let service = Invoicing::new(
				usage,
				Some(stripe.map_or(&simulator as &dyn InvoiceProvider, |provider| provider)),
			);
			let wallet = Wallet {
				owner_id: owner,
				bucket,
				wallet: wallet.unwrap_or_default(),
			};
			let result = service
				.buy_pack(
					PackPurchaseOptions {
						wallet: &wallet,
						pack: &pack,
						key: key.as_deref(),
					},
					at,
				)
				.await?;
			return Ok(serde_json::to_value(result)?);
		}
		InvoiceInput::PackCheckout {
			owner,
			name,
			email,
			return_url,
			at,
			bucket,
			pack,
			wallet,
		} => {
			let url = service
				.pack_checkout_url(
					PackCheckoutOptions {
						customer: CardSetupOptions {
							owner_id: &owner,
							name: &name,
							email: &email,
							return_url: &return_url,
						},
						bucket: &bucket,
						pack: &pack,
						wallet: wallet.as_deref(),
					},
					at,
				)
				.await?;
			return Ok(json!({ "url": url }));
		}
		InvoiceInput::CreditPurchases { owner } => {
			return Ok(serde_json::to_value(
				service.credit_purchases(&owner).await?,
			)?)
		}
		InvoiceInput::CardSetup {
			owner,
			name,
			email,
			return_url,
			at,
		} => {
			let url = service
				.card_setup_url(
					CardSetupOptions {
						owner_id: &owner,
						name: &name,
						email: &email,
						return_url: &return_url,
					},
					at,
				)
				.await?;
			return Ok(json!({ "url": url }));
		}
		InvoiceInput::Portal { owner, return_url } => {
			return Ok(json!({ "url": service.portal_url(&owner, &return_url).await? }));
		}
		InvoiceInput::Configure {
			owner,
			at,
			saved_card,
			complimentary,
		} => {
			if stripe.is_some() && saved_card.is_some() {
				return Err("synthetic billing outcomes require Notes simulation mode".into());
			}
			match saved_card {
				Some(true) => {
					let card = CardSummary {
						brand: "visa".into(),
						last4: "4242".into(),
						exp_month: 12,
						exp_year: 2050,
					};
					service
						.save_verified_card(&owner, &format!("notes:{owner}"), &card, at)
						.await?;
				}
				Some(false) => {
					service
						.remove_verified_card(&owner, &format!("notes:{owner}"))
						.await?
				}
				None => {}
			}
			if let Some(enabled) = complimentary {
				service.set_complimentary(&owner, enabled, at).await?;
			}
		}
		InvoiceInput::Close {
			start,
			end,
			at,
			payment,
			drop_response,
		} => {
			if stripe.is_some() {
				if payment.is_some() || drop_response {
					return Err("synthetic billing outcomes require Notes simulation mode".into());
				}
				let tally = service.invoice_period(Period { start, end }, at).await?;
				return Ok(
					json!({ "invoiced": tally.invoiced, "failed": tally.failed, "calls": [] }),
				);
			}
			let provider = NotesInvoiceProvider {
				payment,
				drop_response,
				..Default::default()
			};
			let tally = Invoicing::new(usage, Some(&provider))
				.invoice_period(Period { start, end }, at)
				.await?;
			let calls = provider
				.calls
				.into_inner()
				.map_err(|_| "invoice calls lock")?;
			return Ok(
				json!({ "invoiced": tally.invoiced, "failed": tally.failed, "calls": calls }),
			);
		}
		InvoiceInput::History { owner } => {
			return Ok(serde_json::to_value(service.history(&owner, 24).await?)?)
		}
		InvoiceInput::Event { owner, at, payment } => {
			if stripe.is_some() {
				return Err("synthetic billing outcomes require Notes simulation mode".into());
			}
			service
				.apply_verified_payment(&format!("notes:{owner}"), &payment, at)
				.await?;
		}
		InvoiceInput::Account { owner, at } => {
			return Ok(json!({
				"standing": service.standing(&owner, at).await?,
				"hasBilling": service.has_billing(&owner, at).await?,
			}));
		}
		InvoiceInput::Spend { owner, at, monthly } => {
			return Ok(serde_json::to_value(
				service.check_spend(&owner, monthly, at).await?,
			)?);
		}
		InvoiceInput::Limit { owner, at, limit } => {
			service.set_spend_limit(&owner, limit, at).await?
		}
		InvoiceInput::Adjust {
			owner,
			provider_id,
			adjustment,
		} => {
			if stripe.is_some() {
				return Err("synthetic billing outcomes require Notes simulation mode".into());
			}
			service
				.apply_verified_adjustment(&format!("notes:{owner}"), &provider_id, adjustment)
				.await?;
		}
		InvoiceInput::ReplayWebhook { event_id, at } => {
			let destination = plan_started_file();
			with_plan_started_file(service, destination.as_deref())
				.replay_webhook(&event_id, at)
				.await?;
		}
	}
	Ok(json!({ "ok": true }))
}
