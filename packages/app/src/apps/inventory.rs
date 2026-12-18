//! Detached feature metadata shared by runtime, maintenance, and browser clients.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::http::Method;

use super::{AppDefinition, AppMenuItem, AppPath, ScheduleDefinition};

/// A model's public name and owned database table.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InventoryModel {
	/// Name declared by the feature.
	pub name: String,
	/// Table owned by the model.
	pub table: String,
}

/// One declared HTTP action's actual method and mounted path.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InventoryRoute {
	/// Uppercase HTTP method.
	pub method: String,
	/// Absolute route pattern.
	pub path: String,
}

/// The scope and default switch shown by the portable catalogue.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InventoryPlugin {
	/// Host-owned scope type.
	pub scope: String,
	/// Default activation policy when explicitly enabled.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub default: Option<String>,
}

/// Public information tied to one compiled or retained release.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryManifest {
	/// Canonical app identity including any parent namespace.
	pub id: String,
	/// Human-readable name.
	pub name: String,
	/// Release that supplied this metadata.
	pub version: String,
	/// Preferred public description.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub description: Option<String>,
	/// Glyph or emoji rendered as plain text.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub icon: Option<String>,
	/// Exact public API generation.
	pub api_version: u32,
	/// Required app identities and generations.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub requires: BTreeMap<String, u32>,
	/// Optional app identities and generations.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub optional: BTreeMap<String, u32>,
	/// Relative source path identifying the public contract, when supplied.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub contract: Option<String>,
	/// Declared default menu links.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub navigation: Option<Vec<AppMenuItem>>,
	/// Independent activation settings, when the feature is a plugin.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub plugin: Option<InventoryPlugin>,
}

/// A calendar cadence or an existing native second-based interval.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum InventoryFrequency {
	/// Repeat every specified number of UTC minutes.
	Minute {
		/// Minute interval.
		interval: u64,
	},
	/// Run at minute zero of every UTC hour.
	Hourly,
	/// Run at the named wall-clock time.
	Daily {
		/// Local time in HH:mm form.
		time: String,
	},
	/// Preserve a native interval outside the portable calendar frequencies.
	Interval {
		/// Seconds between runs.
		seconds: u64,
	},
}

/// A recurrence and its durable queue job.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InventorySchedule {
	/// Canonical feature owner.
	pub owner: String,
	/// Fully qualified schedule name.
	pub name: String,
	/// Execution kind, currently "job".
	pub kind: String,
	/// Calendar frequency.
	pub frequency: InventoryFrequency,
	/// IANA timezone.
	pub timezone: String,
	/// Fully qualified job name.
	pub job_name: String,
	/// Human-readable cadence.
	pub timing: String,
}

/// Inspectable release metadata captured independently of runtime readiness.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct InventoryMetadata {
	/// Manifest from the compiled or retained release.
	pub manifest: InventoryManifest,
	/// Declared model and table bindings.
	pub models: Vec<InventoryModel>,
	/// Declared HTTP actions.
	pub routes: Vec<InventoryRoute>,
	/// Version-independent durable job names.
	pub jobs: Vec<String>,
	/// Recurrence declarations.
	pub schedules: Vec<InventorySchedule>,
}

/// One public catalogue entry with separate code, installation and process status.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppInventory {
	/// Detached, browser-safe metadata.
	#[serde(flatten)]
	pub metadata: InventoryMetadata,
	/// True when the executable contains this definition.
	pub registered: bool,
	/// Durable installation state or "available" for a first installation.
	pub state: &'static str,
	/// True only when the queried runtime admitted this feature.
	pub ready: bool,
	/// Last installed or attempted release.
	pub installed_version: Option<String>,
	/// Target of an incomplete live expansion, when present.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub expanding_to: Option<String>,
}

impl InventoryMetadata {
	/// Projects a compiled feature without invoking its actions, jobs or providers.
	pub(crate) fn compile(owner: &AppPath, definition: &AppDefinition) -> Self {
		let manifest = &definition.manifest;
		let namespace = owner.resource_prefix();
		let mut jobs: Vec<_> = definition
			.jobs
			.iter()
			.map(|job| format!("{namespace}.{}", job.name))
			.collect();
		jobs.sort_unstable();
		jobs.dedup();
		let mut schedules: Vec<_> = definition
			.schedules
			.iter()
			.map(|schedule| describe_schedule(owner, schedule))
			.collect();
		schedules.sort_unstable_by(|first, second| first.name.cmp(&second.name));
		Self {
			manifest: InventoryManifest {
				id: owner.to_string(),
				name: manifest.name.clone(),
				version: manifest.version.clone(),
				description: manifest.description.clone(),
				icon: manifest.icon.clone(),
				api_version: manifest.api_version,
				requires: manifest.requires.clone(),
				optional: manifest.optional.clone(),
				contract: manifest.contract.clone(),
				navigation: super::navigation::declared_navigation(definition),
				plugin: manifest.plugin.as_ref().map(|plugin| InventoryPlugin {
					scope: plugin.scope.clone(),
					default: plugin.default_on.then(|| "on".into()),
				}),
			},
			models: definition
				.models
				.iter()
				.map(|model| InventoryModel {
					name: model.name.clone(),
					table: model.model.table().into(),
				})
				.collect(),
			routes: definition
				.actions
				.iter()
				.filter(|action| !action.upload_continuation)
				.map(|action| InventoryRoute {
					method: method_name(action.method).into(),
					path: action.route_path(owner),
				})
				.collect(),
			jobs,
			schedules,
		}
	}
}

/// Gives a portable route description the transport's canonical verb.
pub(super) fn method_name(method: Method) -> &'static str {
	match method {
		Method::Get => "GET",
		Method::Post => "POST",
		Method::Put => "PUT",
		Method::Patch => "PATCH",
		Method::Delete => "DELETE",
		Method::Head => "HEAD",
		Method::Options => "OPTIONS",
	}
}

/// Computes the same timing label as the scheduler from the typed cadence.
fn describe_schedule(owner: &AppPath, schedule: &ScheduleDefinition) -> InventorySchedule {
	use InventoryFrequency::{Daily, Hourly, Interval, Minute};
	let (frequency, timezone) = match &schedule.daily {
		Some(daily) => {
			let (time, timezone) = daily.definition();
			(Daily { time }, timezone)
		}
		None => {
			let seconds = schedule.interval_seconds;
			let frequency = match seconds {
				3600 => Hourly,
				60..=1800 if 3600 % seconds == 0 && seconds % 60 == 0 => Minute {
					interval: seconds / 60,
				},
				_ => Interval { seconds },
			};
			(frequency, "UTC")
		}
	};
	let namespace = owner.resource_prefix();
	InventorySchedule {
		owner: owner.to_string(),
		name: format!("{namespace}.{}", schedule.name),
		kind: "job".into(),
		frequency,
		timezone: timezone.into(),
		job_name: format!("{namespace}.{}", schedule.job),
		timing: crate::scheduler::schedule_timing(
			schedule.daily.as_ref(),
			schedule.interval_seconds,
		),
	}
}
