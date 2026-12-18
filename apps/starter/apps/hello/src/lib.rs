//! A feature crate with the same app definition contract as an external package.

use db3_app::db::fields::{StringField, UlidField};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use db3_app::apps::{
	ActionDefinition, AppDefinition, AppManifest, AppPath, JobDefinition, ModelDefinition,
	ScheduleDefinition,
};
use db3_app::cli::{CommandDefinition, CommandOutput};
use db3_app::db::migrations::{Migration, MigrationSafety, MigrationScope, MigrationSet};
use db3_app::db::{Field, Model};
use db3_app::http::{Method, Response};
use db3_app::queue::JobOutcome;
use db3_app::App;
use serde_json::{json, Value};

/// Small app-owned service shared by the HTTP and command contributions.
#[derive(Default)]
pub struct GreetingService {
	calls: AtomicUsize,
}

impl GreetingService {
	/// Returns a greeting and the number of invocations in this app scope.
	pub fn greet(&self, name: &str) -> Value {
		json!({
			"greeting": format!("Hello, {name}"),
			"calls": self.calls.fetch_add(1, Ordering::SeqCst) + 1,
		})
	}
}

/// Declares the reusable Hello app and its nested Reports app without opening resources.
///
/// The model and immutable migration are available for explicit inspection and
/// planning. No SQL is applied and declared jobs/schedules do not start workers.
pub fn definition() -> Result<AppDefinition, Box<dyn std::error::Error>> {
	let owner = AppPath::new("hello")?;
	let mut hello = greeting_definition(&owner, "Hello")?;
	hello.models.push(ModelDefinition::new(
		"Message",
		Model::new(
			"hello_messages",
			"id",
			vec![
				Field::new("id", UlidField::default()).required(),
				Field::new("message", StringField::new(255)).required(),
			],
		)?,
	));
	hello.migrations = Some(MigrationSet::new(
		MigrationScope::new(owner.as_str())?,
		"0.1.0".parse()?,
		vec![Migration::new(
			"20261109000100_create_messages",
			include_bytes!("../server/database/migrations/20261109000100_create_messages.sql")
				.to_vec(),
			None,
			MigrationSafety::Additive,
		)?],
	)?);
	let job_owner = owner.clone();
	hello
		.jobs
		.push(JobDefinition::new("refresh", 1).handle(move |context| {
			let owner = job_owner.clone();
			async move {
				let name = context
					.delivery
					.record
					.data
					.get("name")
					.and_then(Value::as_str)
					.unwrap_or("background visitor");
				let result = service(&context.app, &owner).greet(name);
				println!("{}: {result}", context.delivery.record.id);
				JobOutcome::Success
			}
		}));
	hello
		.schedules
		.push(ScheduleDefinition::new("hourly", "refresh", 1, 3_600));
	hello
		.children
		.push(greeting_definition(&owner.child("reports")?, "Reports")?);
	Ok(hello)
}

/// Uses the same contribution pattern for parent and child with isolated service identity.
fn greeting_definition(
	owner: &AppPath,
	name: &str,
) -> Result<AppDefinition, Box<dyn std::error::Error>> {
	let id = owner
		.as_str()
		.rsplit('/')
		.next()
		.expect("validated app path has a segment");
	let mut definition = AppDefinition::new(AppManifest::new(id, name, "0.1.0")?);
	let action_owner = owner.clone();
	definition.actions.push(ActionDefinition::new(
		Method::Get,
		"greeting",
		"show",
		move |_, host| {
			let owner = action_owner.clone();
			async move {
				let result = service(&host, &owner).greet("visitor");
				Ok(Response::json(200, result.to_string()))
			}
		},
	)?);
	let command_owner = owner.clone();
	definition.commands.push(
		CommandDefinition::new("greet", "Greet a visitor", move |context| {
			let owner = command_owner.clone();
			async move {
				let name = context
					.arguments
					.get("name")
					.map(String::as_str)
					.unwrap_or("visitor");
				Ok(CommandOutput::success(
					service(&context.app, &owner).greet(name),
				))
			}
		})?
		.argument("name", false)?,
	);
	Ok(definition)
}

/// Resolves this module's public service without creating another framework host.
fn service(host: &App, owner: &AppPath) -> Arc<GreetingService> {
	host.app_service(owner, GreetingService::default)
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
