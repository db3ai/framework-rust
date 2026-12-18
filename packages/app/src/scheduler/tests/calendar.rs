use super::*;
use chrono::DateTime;

/// Converts exact source-style UTC test instants without depending on the host timezone.
fn instant(value:&str)->i64 { DateTime::parse_from_rfc3339(value).unwrap().timestamp() }

/// Daily times follow summer offsets, skip spring gaps, and emit both UTC minutes of an autumn fold.
#[test]
fn local_daily_recurrence_preserves_source_dst_behavior() {
	let midnight=DailySchedule::new("00:00","Europe/London").unwrap();
	assert_eq!(midnight.next_after(instant("2026-07-10T20:00:00Z")),Some(instant("2026-07-10T23:00:00Z")));
	let fold=DailySchedule::new("01:30","Europe/London").unwrap();
	assert_eq!(fold.next_after(instant("2026-10-24T23:59:00Z")),Some(instant("2026-10-25T00:30:00Z")));
	assert_eq!(fold.next_after(instant("2026-10-25T00:30:00Z")),Some(instant("2026-10-25T01:30:00Z")));
	assert_eq!(fold.next_after(instant("2026-10-25T01:30:00Z")),Some(instant("2026-10-26T01:30:00Z")));
	assert_eq!(fold.next_after(instant("2026-03-29T00:00:00Z")),Some(instant("2026-03-30T00:30:00Z")));
}

/// Invalid declarations fail at construction instead of creating silent or host-dependent schedules.
#[test]
fn invalid_calendar_options_are_rejected() {
	for time in ["1:30","24:00","00:60","12:01:00","aa:bb","１２:01"] { assert!(DailySchedule::new(time,"UTC").is_err()); }
	assert!(DailySchedule::new("12:00","Mars/Olympus").is_err());
	assert_eq!(DailySchedule::new("12:00","Asia/Kathmandu").unwrap().next_after(instant("2026-01-01T00:00:00Z")),Some(instant("2026-01-01T06:15:00Z")));
}
