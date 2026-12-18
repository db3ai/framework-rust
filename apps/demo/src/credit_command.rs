//! Applies one trusted credit wallet operation through the Notes console.

use chrono::{DateTime, Utc};
use db3_app::{
	billing::{CreditAllowance, CreditGrant, CreditHold, CreditSpend, Credits, Pricing, Wallet},
	db::Database,
};
use db3_demo::DemoResult;
use serde::Deserialize;
use serde_json::{json, to_value, Value};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreditCommand {
	op: String,
	#[serde(default)]
	owner_id: String,
	#[serde(default)]
	wallet: String,
	#[serde(default)]
	bucket: String,
	#[serde(default)]
	key: String,
	#[serde(default)]
	source: String,
	credits: Option<u32>,
	#[serde(default)]
	overdraw: bool,
	total: Option<u32>,
	pack: Option<String>,
	cost_minor: Option<f64>,
	at: Option<String>,
	expires_at: Option<String>,
	until: Option<String>,
	allowance: Option<AllowanceInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AllowanceInput {
	credits: u32,
	anchor: Option<String>,
	#[serde(default)]
	first_period: FirstPeriod,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum FirstPeriod {
	#[default]
	Full,
	Prorated,
}

const HELP: &str = "notes:credits FILE (balance, can-start, grant, hold, release, spend, spend-for-admission, settle, refund, set-allowance, pause-allowance, resume-allowance, end-allowance, set-auto-top-up or auto-top-ups)";

/// Loads the operator input and the checked-in pricing before opening an owned database connection.
pub(super) fn run() -> DemoResult {
	let mut args = std::env::args_os().skip(2);
	let file = args.next().ok_or(HELP)?;
	if args.next().is_some() {
		return Err(HELP.into());
	}
	if file == "--help" {
		println!("{HELP}");
		return Ok(());
	}
	let command: CreditCommand = serde_json::from_slice(&std::fs::read(file)?)?;
	let clock = command.at.as_deref().map(parse_time).transpose()?;
	let pricing = Pricing::parse(&std::fs::read("db3/billing.json")?)?;
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let output = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let database = Database::connect(&url, 2).await?;
			let mut credits =
				db3_demo::configured_credit_payments(Credits::new(database.clone(), pricing))?;
			if let Some(clock) = clock {
				credits = credits.with_clock(move || clock);
			}
			let result = execute(&credits, command).await;
			database.close().await;
			result
		})?;
	println!("{output}");
	Ok(())
}

/// Delegates a validated wallet command and returns its committed response.
async fn execute(credits: &Credits, input: CreditCommand) -> DemoResult<Value> {
	let wallet = Wallet {
		owner_id: input.owner_id,
		wallet: input.wallet,
		bucket: input.bucket,
	};
	let key = input.key;
	let source = input.source;
	match input.op.as_str() {
		"auto-top-ups" => return Ok(to_value(credits.auto_top_ups(&wallet.owner_id).await?)?),
		"set-auto-top-up" => {
			credits
				.set_auto_top_up(&wallet, input.pack.as_deref())
				.await?
		}
		"balance" => return Ok(to_value(credits.balance(&wallet).await?)?),
		"can-start" => return Ok(json!({"allowed": credits.can_start(&wallet).await?})),
		"grant" => {
			credits
				.grant(
					&wallet,
					&CreditGrant {
						key,
						source,
						credits: input.credits.ok_or("credit grant requires credits")?,
						expires_at: input.expires_at.as_deref().map(parse_time).transpose()?,
					},
				)
				.await?
		}
		"hold" => {
			return Ok(to_value(
				credits
					.hold(
						&wallet,
						&CreditHold {
							key,
							credits: input.credits.ok_or("credit hold requires credits")?,
							until: parse_time(
								input
									.until
									.as_deref()
									.ok_or("credit hold requires an expiry")?,
							)?,
						},
					)
					.await?,
			)?);
		}
		"release" => credits.release(&key).await?,
		"spend" => {
			return Ok(to_value(
				credits
					.spend(
						&wallet,
						&CreditSpend {
							key,
							source,
							credits: input.credits.ok_or("credit spend requires credits")?,
							overdraw: input.overdraw,
						},
					)
					.await?,
			)?);
		}
		"spend-for-admission" => {
			let debit = CreditSpend {
				key,
				source,
				credits: input.credits.ok_or("credit admission requires credits")?,
				overdraw: false,
			};
			return Ok(to_value(
				credits.spend_for_admission(&wallet, &debit).await?,
			)?);
		}
		"settle" => {
			let total = match (input.total, input.cost_minor) {
				(Some(total), None) => total,
				(None, Some(cost)) => credits.for_cost(&wallet.bucket, cost)?,
				_ => return Err("credit settlement requires total or costMinor".into()),
			};
			return Ok(to_value(
				credits.settle(&wallet, &key, &source, total).await?,
			)?);
		}
		"refund" => credits.refund(&key).await?,
		"set-allowance" => {
			let input = input
				.allowance
				.ok_or("set-allowance requires an allowance")?;
			credits
				.set_allowance(
					&wallet,
					Some(&CreditAllowance {
						credits: input.credits,
						anchor: input.anchor.as_deref().map(parse_time).transpose()?,
						prorated: matches!(input.first_period, FirstPeriod::Prorated),
					}),
				)
				.await?;
		}
		"pause-allowance" => credits.pause_allowance(&wallet).await?,
		"resume-allowance" => credits.resume_allowance(&wallet).await?,
		"end-allowance" => credits.set_allowance(&wallet, None).await?,
		_ => return Err(HELP.into()),
	}
	Ok(json!({"ok": true}))
}

/// Reads explicit RFC 3339 timestamps independently of the operator's time zone.
fn parse_time(raw: &str) -> DemoResult<DateTime<Utc>> {
	Ok(DateTime::parse_from_rfc3339(raw)?.with_timezone(&Utc))
}
