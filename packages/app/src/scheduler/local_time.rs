//! Resolves a submitted calendar time before the application writes or queues a schedule.

use std::{str::FromStr, sync::LazyLock};

use chrono::{DateTime, LocalResult, NaiveDateTime, Offset, TimeDelta, TimeZone, Utc};
use chrono_tz::{GapInfo, TZ_VARIANTS, Tz};
use regex::Regex;

use super::SchedulerError;

static LOCAL_DATETIME: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(?::[0-5][0-9](?:\.[0-9]{1,9})?)?$")
		.expect("valid ISO local datetime pattern")
});

/// Selects the result when a submitted civil time is skipped or repeated by a clock change.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TimeDisambiguation {
	/// Refuse skipped and repeated times.
	#[default]
	Reject,
	/// Choose the earlier UTC instant.
	Earlier,
	/// Choose the later UTC instant.
	Later,
	/// Use the earlier repeat or move a skipped time forward by the gap.
	Compatible,
}

impl FromStr for TimeDisambiguation {
	type Err = SchedulerError;

	/// Reads the lower-case names accepted by scheduling settings and commands.
	fn from_str(value: &str) -> Result<Self, Self::Err> {
		match value {
			"reject" => Ok(Self::Reject),
			"earlier" => Ok(Self::Earlier),
			"later" => Ok(Self::Later),
			"compatible" => Ok(Self::Compatible),
			_ => Err(SchedulerError::Definition(
				"choose a local time policy of reject, earlier, later or compatible".into(),
			)),
		}
	}
}

/// Resolves an ISO local datetime in an IANA timezone and preserves fractional seconds in UTC.
pub fn resolve_local_datetime(
	value: &str,
	timezone: &str,
	policy: TimeDisambiguation,
) -> Result<DateTime<Utc>, SchedulerError> {
	if !LOCAL_DATETIME.is_match(value) {
		return Err(invalid_date_time());
	}
	let format = if value.len() == 16 {
		"%Y-%m-%dT%H:%M"
	} else {
		"%Y-%m-%dT%H:%M:%S%.f"
	};
	let wall = NaiveDateTime::parse_from_str(value, format).map_err(|_| invalid_date_time())?;
	let timezone = named_timezone(timezone)?;
	match timezone.from_local_datetime(&wall) {
		LocalResult::Single(instant) => Ok(instant.with_timezone(&Utc)),
		LocalResult::Ambiguous(first, last) => match policy {
			TimeDisambiguation::Reject => Err(SchedulerError::Definition(
				"the local time occurs twice in this timezone".into(),
			)),
			TimeDisambiguation::Later => Ok(last.with_timezone(&Utc)),
			TimeDisambiguation::Earlier | TimeDisambiguation::Compatible => {
				Ok(first.with_timezone(&Utc))
			}
		},
		LocalResult::None => resolve_gap(wall, timezone, policy),
	}
}

/// Returns the ISO calendar day of an instant in an explicitly selected IANA timezone.
pub fn calendar_date_in_timezone(
	instant: DateTime<Utc>,
	timezone: &str,
) -> Result<String, SchedulerError> {
	Ok(instant
		.with_timezone(&named_timezone(timezone)?)
		.format("%Y-%m-%d")
		.to_string())
}

/// Finds an IANA identifier or link using the runtime's timezone database.
fn named_timezone(name: &str) -> Result<Tz, SchedulerError> {
	name.parse::<Tz>()
		.ok()
		.or_else(|| {
			TZ_VARIANTS
				.iter()
				.copied()
				.find(|timezone| timezone.name().eq_ignore_ascii_case(name))
		})
		.ok_or_else(|| SchedulerError::Definition("a named IANA timezone is required".into()))
}

/// Resolves a gap using the offsets on its two edges, including partial-hour and skipped-day transitions.
fn resolve_gap(
	wall: NaiveDateTime,
	timezone: Tz,
	policy: TimeDisambiguation,
) -> Result<DateTime<Utc>, SchedulerError> {
	let skipped =
		|| SchedulerError::Definition("the local time is skipped in this timezone".into());
	if policy == TimeDisambiguation::Reject {
		return Err(skipped());
	}
	let gap = GapInfo::new(&wall, &timezone).ok_or_else(skipped)?;
	let offset = if policy == TimeDisambiguation::Earlier {
		gap.end.map(|after| after.offset().fix())
	} else {
		gap.begin.map(|(_, before)| before.fix())
	};
	let seconds = offset.ok_or_else(skipped)?.local_minus_utc();
	wall.and_utc()
		.checked_sub_signed(TimeDelta::seconds(i64::from(seconds)))
		.ok_or_else(invalid_date_time)
}

/// Reports invalid calendar values without including user-provided input in diagnostics.
fn invalid_date_time() -> SchedulerError {
	SchedulerError::Definition("an ISO local date and time is required".into())
}
