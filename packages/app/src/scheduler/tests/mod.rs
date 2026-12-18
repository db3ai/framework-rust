use super::*;
use crate::apps::ScheduleDefinition;
use serde::Deserialize;

/// Computes absolute interval boundaries without iterating elapsed seconds.
#[test]
fn calculates_aligned_occurrences_and_handles_overflow() {
	assert_eq!(next_due(-1, 10), Some(0));
	assert_eq!(next_due(19, 10), Some(20));
	assert_eq!(next_due(20, 10), Some(30));
	assert_eq!(next_due(i64::MAX, 1), None);
}

/// JSON objects with different source key ordering retain the same data identity.
#[test]
fn canonical_payload_identity_is_unambiguous() {
	let first: Value = serde_json::from_str(r#"{"b":2,"a":{"z":3,"y":[1,2]}}"#).unwrap();
	let second: Value = serde_json::from_str(r#"{"a":{"y":[1,2],"z":3},"b":2}"#).unwrap();
	assert_eq!(canonical_json(&first), canonical_json(&second));
	assert_ne!(occurrence_key("one", 20), occurrence_key("one", 21));
	assert_ne!(occurrence_key("one", 20), occurrence_key("two", 20));
}

/// Durable coverage changes identity when interval, payload version or queue policy changes.
#[test]
fn fingerprints_all_execution_relevant_configuration() {
	let mut declaration = RegisteredSchedule {
		owner: AppPath::new("reports").unwrap(),
		name: "reports.hourly".into(),
		job: "reports.refresh".into(),
		payload_version: 1,
		interval_seconds: 60,
		daily:None,
	};
	let mut binding = ScheduleBinding::new("reports.hourly", serde_json::json!({"scope": "all"}));
	let original = binding_fingerprint(&declaration, &binding);
	declaration.interval_seconds = 120;
	assert_ne!(original, binding_fingerprint(&declaration, &binding));
	declaration.interval_seconds = 60;
	declaration.payload_version = 2;
	assert_ne!(original, binding_fingerprint(&declaration, &binding));
	declaration.payload_version = 1;
	binding.max_attempts = 4;
	assert_ne!(original, binding_fingerprint(&declaration, &binding));
	assert_ne!(
		schedule_identity(&AppPath::new("crm/reports").unwrap(), "crm.reports.hourly"),
		schedule_identity(&AppPath::new("crm_reports").unwrap(), "crm_reports.hourly")
	);
}

#[derive(Deserialize)]
struct CalendarFixture {
	calendar: Vec<CalendarCase>,
	invalid: Vec<CalendarCase>,
}

#[derive(Deserialize)]
struct CalendarCase {
	kind: String,
	label: Option<String>,
	time: Option<String>,
	timezone: Option<String>,
	minutes: Option<u64>,
	after: Option<String>,
	next: Option<String>,
}

/// Uses the actual app registration constructors for every shared calendar case.
fn calendar_definition(example: &CalendarCase) -> Result<ScheduleDefinition, SchedulerError> {
	let name = "workspace-summary";
	match example.kind.as_str() {
		"minute" => ScheduleDefinition::every_minutes(name, "refresh", 1, example.minutes.unwrap()),
		"hourly" => Ok(ScheduleDefinition::hourly(name, "refresh", 1)),
		"daily" => ScheduleDefinition::daily_at(
			name, "refresh", 1, example.time.as_deref().unwrap(), example.timezone.as_deref().unwrap(),
		),
		_ => panic!("unexpected calendar case"),
	}
}

/// Checks strict UTC boundaries and local gap/fold handling against the pinned calendar contract.
#[test]
#[ignore = "set DB3_CONTRACTS_DIR to the shared editions fixture"]
fn shared_scheduler_calendar_contract() {
	let contracts = std::path::PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").unwrap());
	let data = std::fs::read(contracts.join("fixtures/scheduler-v1.json")).unwrap();
	let fixture: CalendarFixture = serde_json::from_slice(&data).unwrap();
	for entry in fixture.calendar {
		let schedule = calendar_definition(&entry).unwrap();
		let after = chrono::DateTime::parse_from_rfc3339(entry.after.as_deref().unwrap()).unwrap().timestamp();
		let expected = chrono::DateTime::parse_from_rfc3339(entry.next.as_deref().unwrap()).unwrap().timestamp();
		let due = match schedule.daily {
			Some(daily) => daily.next_after(after),
			None => next_due(after, schedule.interval_seconds as i64),
		};
		assert_eq!(due, Some(expected), "{:?}", entry.label);
	}
	for entry in fixture.invalid {
		assert!(calendar_definition(&entry).is_err());
	}
}
