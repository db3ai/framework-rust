//! Offline compiler for one Cloud table design transition received on standard input.

use std::io::{self, Read, Write};
use std::process::ExitCode;

use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::tables::{table_schema, TableDefinition, TableMigrationArtifact};
use serde::{Deserialize, Serialize};

const MAX_REQUEST: u64 = 4 << 20;

/// The branch's committed lineage and complete source sets before and after the edit.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
	version: u8,
	id: String,
	previous: Option<SchemaSnapshot>,
	current: Vec<TableDefinition>,
	next: Vec<TableDefinition>,
}

/// A plan result without an artifact when the edit affects presentation only.
#[derive(Serialize)]
struct Response {
	version: u8,
	artifact: Option<TableMigrationArtifact>,
}

/// Runs the planner without initializing application services, a database or a provider.
fn main() -> ExitCode {
	match run(io::stdin().lock(), io::stdout().lock()) {
		Ok(()) => ExitCode::SUCCESS,
		Err(error) => {
			eprintln!("{error}");
			ExitCode::FAILURE
		}
	}
}

/// Checks the committed source before generating a reviewed additive migration.
fn run(input: impl Read, mut output: impl Write) -> Result<(), Box<dyn std::error::Error>> {
	let mut raw = Vec::new();
	input.take(MAX_REQUEST + 1).read_to_end(&mut raw)?;
	if raw.len() as u64 > MAX_REQUEST {
		return Err("expected a table plan request up to 4 MiB".into());
	}
	let request: Request = serde_json::from_slice(&raw)?;
	if request.version != 1 {
		return Err("expected version 1 table plan request".into());
	}
	let previous = request.previous.unwrap_or_default();
	let current = table_schema(&request.current)?;
	if previous.hash()? != current.hash()? {
		return Err("branch table designs differ from their reviewed migrations".into());
	}
	let desired = table_schema(&request.next)?;
	let plan = SchemaPlan::between(&current, &desired)?;
	let policy = MigrationPolicy::default();
	let artifact = if plan.safe_changes.is_empty() && plan.blocked_changes.is_empty() {
		None
	} else {
		Some(TableMigrationArtifact::from_plan(
			&plan,
			&desired,
			&request.id,
			policy,
		)?)
	};
	serde_json::to_writer(
		&mut output,
		&Response {
			version: 1,
			artifact,
		},
	)?;
	writeln!(output)?;
	Ok(())
}
