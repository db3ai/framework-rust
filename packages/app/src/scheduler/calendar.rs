//! Calendar recurrence evaluated as exact UTC occurrences, including both sides of a DST fold.
use super::SchedulerError;
use chrono::{Days, LocalResult, TimeZone, Utc};
use chrono_tz::Tz;

/// One daily local wall-clock minute in a validated IANA timezone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DailySchedule {
	hour: u32,
	minute: u32,
	timezone: Tz,
}
impl DailySchedule {
	/// Validates an exact `HH:MM` time and timezone without starting a timer or opening a database.
	pub fn new(time: &str, timezone: &str) -> Result<Self, SchedulerError> {
		let time = time.trim();
		let timezone = timezone.trim();
		let invalid = || SchedulerError::Definition("daily schedules require HH:MM and an IANA timezone".into());
		let bytes=time.as_bytes();
		if bytes.len()!=5 || bytes[2]!=b':' || ![bytes[0],bytes[1],bytes[3],bytes[4]].iter().all(u8::is_ascii_digit) {
			return Err(invalid());
		}
		let hour=time[..2].parse::<u32>().map_err(|_|invalid())?;
		let minute=time[3..].parse::<u32>().map_err(|_|invalid())?;
		if hour>23 || minute>59 { return Err(invalid()); }
		let timezone=timezone.parse::<Tz>().map_err(|_|invalid())?;
		Ok(Self {hour,minute,timezone})
	}
	/// Returns the canonical local minute and timezone used in durable configuration fingerprints.
	pub fn definition(&self) -> (String,&'static str) {
		(format!("{:02}:{:02}",self.hour,self.minute),self.timezone.name())
	}
	/// Finds the next UTC occurrence, skipping nonexistent local times and preserving repeated minutes.
	pub fn next_after(&self, checkpoint:i64) -> Option<i64> {
		let date=chrono::DateTime::from_timestamp(checkpoint,0)?.with_timezone(&self.timezone).date_naive();
		let mut next=None;
		for offset in 0..4 {
			let local=date.checked_add_days(Days::new(offset))?.and_hms_opt(self.hour,self.minute,0)?;
			let candidates=match self.timezone.from_local_datetime(&local) {
				LocalResult::Single(instant)=>vec![instant.with_timezone(&Utc).timestamp()],
				LocalResult::Ambiguous(first,second)=>vec![first.timestamp(),second.timestamp()],
				LocalResult::None=>vec![],
			};
			for candidate in candidates {
				if candidate>checkpoint && candidate>=0 && next.is_none_or(|current|candidate<current) { next=Some(candidate); }
			}
			if next.is_some() { return next; }
		}
		None
	}
}

/// Formats the cadence shared by scheduled occurrences and catalogue metadata.
pub(crate) fn schedule_timing(daily: Option<&DailySchedule>, seconds: u64) -> String {
	if let Some(daily) = daily {
		let (time, zone) = daily.definition();
		return format!("Daily at {time} {zone}");
	}
	match seconds {
		60 => "Every minute".into(),
		3_600 => "Hourly".into(),
		seconds if seconds % 60 == 0 => format!("Every {} minutes", seconds / 60),
		seconds => format!("Every {seconds} seconds"),
	}
}

#[cfg(test)]
#[path="tests/calendar.rs"]
mod tests;
