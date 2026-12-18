//! Reports a proposed schedule without starting the Notes application.

use chrono::{DateTime, Datelike, Utc};
use db3_app::scheduler::{TimeDisambiguation, calendar_date_in_timezone, resolve_local_datetime};
use db3_demo::DemoResult;
use std::io::{self, Write};

/// Resolves a Notes schedule from the same public helpers used by a Rust application.
pub(crate) fn run() -> DemoResult {
	let args = std::env::args_os()
		.skip(2)
		.map(|value| value.into_string())
		.collect::<Result<Vec<_>, _>>()
		.map_err(|_| "schedule arguments must be UTF-8")?;
	if args.as_slice() == ["--help"] {
		println!("notes:resolve-local-time LOCAL_DATETIME TIMEZONE [POLICY]");
		return Ok(());
	}
	if !(2..=3).contains(&args.len()) {
		return Err("use notes:resolve-local-time LOCAL_DATETIME TIMEZONE [POLICY]".into());
	}
	let timezone = &args[1];
	let policy: TimeDisambiguation = args
		.get(2)
		.map(String::as_str)
		.unwrap_or("reject")
		.parse()?;
	let instant = resolve_local_datetime(&args[0], timezone, policy)?;
	let result = serde_json::json!({
		"instant": format_instant(instant),
		"calendarDate": calendar_date_in_timezone(instant, timezone)?,
	});
	let mut output = io::stdout().lock();
	serde_json::to_writer(&mut output, &result)?;
	writeln!(output)?;
	Ok(())
}

/// Formats a UTC instant without padding beyond its last significant subsecond digit.
fn format_instant(instant: DateTime<Utc>) -> String {
	let year = instant.year();
	let year = if (0..=9999).contains(&year) {
		format!("{year:04}")
	} else {
		format!("{year:+07}")
	};
	let rest = instant.format("-%m-%dT%H:%M:%S%.9f").to_string();
	format!(
		"{year}{}Z",
		rest.trim_end_matches('0').trim_end_matches('.')
	)
}
