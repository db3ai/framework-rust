//! Runs trusted metering operations without the Notes HTTP or worker roles.

use chrono::{DateTime, SecondsFormat, Utc};
use db3_app::{
	billing::{Pricing, Usage, Use},
	db::Database,
};
use db3_demo::DemoResult;

const HELP: &str = "notes:usage:start OWNER RESOURCE PRICE TIME
notes:usage:stop OWNER RESOURCE TIME
notes:usage:record OWNER RECEIPT PRICE QUANTITY TIME
notes:usage:preview OWNER TIME";

/// Reads one local command and prints the receipt or invoice preview.
pub(super) fn run() -> DemoResult {
	let args: Vec<String> = std::env::args().skip(1).collect();
	let words: Vec<&str> = args.iter().map(String::as_str).collect();
	let at = match words.as_slice() {
		["notes:usage:start", _, _, _, at]
		| ["notes:usage:stop", _, _, at]
		| ["notes:usage:record", _, _, _, _, at]
		| ["notes:usage:preview", _, at] => *at,
		[
			"notes:usage:start" | "notes:usage:stop" | "notes:usage:record" | "notes:usage:preview",
			"--help",
		] => {
			println!("{HELP}");
			return Ok(());
		}
		_ => return Err(HELP.into()),
	};
	let at = DateTime::parse_from_rfc3339(at)
		.map_err(|_| "supply a billing time in RFC 3339")?
		.with_timezone(&Utc);
	let pricing = Pricing::parse(&std::fs::read("db3/billing.json")?)?;
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let output = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let database = Database::connect(&url, 2).await?;
			let usage = Usage::new(database.clone(), pricing);
			let result = execute(&usage, &words, at).await;
			database.close().await;
			result
		})?;
	println!("{output}");
	Ok(())
}

/// Executes validated metering inputs or serializes the shared month-to-date preview.
async fn execute(usage: &Usage, args: &[&str], at: DateTime<Utc>) -> DemoResult<serde_json::Value> {
	match args {
		["notes:usage:start", owner, resource, price, _] => {
			usage.start(owner, resource, price, at).await?
		}
		["notes:usage:stop", owner, resource, _] => usage.stop(owner, resource, at).await?,
		["notes:usage:record", owner, key, price, quantity, _] => {
			let quantity = quantity
				.parse::<u32>()
				.ok()
				.filter(|_| quantity.bytes().all(|byte| byte.is_ascii_digit()))
				.ok_or("supply an unsigned 32-bit quantity")?;
			usage
				.record(
					owner,
					&Use {
						key: (*key).into(),
						price: (*price).into(),
						quantity,
						at,
					},
				)
				.await?;
		}
		["notes:usage:preview", owner, _] => {
			let preview = usage.preview(owner, at).await?;
			return Ok(serde_json::json!({
				"period": {
					"start": preview.period.start.to_rfc3339_opts(SecondsFormat::Millis, true),
					"end": preview.period.end.to_rfc3339_opts(SecondsFormat::Millis, true)
				},
				"lines": preview.lines,
				"amount": preview.amount,
				"currency": preview.currency
			}));
		}
		_ => return Err(HELP.into()),
	}
	Ok(serde_json::json!({"ok": true}))
}
