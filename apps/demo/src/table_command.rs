//! Schema review and catalog inspection commands for the Notes project.

use std::ffi::OsStr;
use std::io::{self, Write};

use db3_app::db::migrations::{
	inspect_schema, InspectionSnapshot, MigrationPolicy, SchemaPlan, SchemaSnapshot,
};
use db3_app::db::tables::{
	table_schema, FileTableDefinitionStore, TableMigrationArtifact, TableRelease,
};
use db3_app::db::Database;
use db3_demo::DemoResult;
use serde_json::json;

/// Compares the reviewed snapshot to MariaDB without starting the Notes listener or workers.
pub(super) fn inspect() -> DemoResult {
	const USAGE: &str = "db:schema-inspect SNAPSHOT";
	let arguments: Vec<_> = std::env::args_os().skip(2).collect();
	if arguments.as_slice() == [OsStr::new("--help")] {
		println!("{USAGE}");
		return Ok(());
	}
	let [path] = arguments.as_slice() else {
		return Err(format!("use {USAGE}").into());
	};
	if path.to_string_lossy().starts_with("--") {
		return Err(format!("use {USAGE}").into());
	}
	let snapshot: InspectionSnapshot = serde_json::from_slice(&std::fs::read(path)?)?;
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let report = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let database = Database::connect(&url, 1).await?;
			let report = tokio::time::timeout(
				std::time::Duration::from_secs(30),
				inspect_schema(database.pool(), &snapshot),
			)
			.await;
			database.close().await;
			Ok::<_, Box<dyn std::error::Error + Send + Sync>>(report??)
		})?;
	let mut output = io::stdout().lock();
	serde_json::to_writer(&mut output, &report)?;
	writeln!(output)?;
	if report.schema_matches {
		Ok(())
	} else {
		Err("live catalog differs from the requested schema".into())
	}
}

/// Prints a snapshot or a reviewed migration plan without opening a database connection.
pub(super) fn run() -> DemoResult {
	let args: Vec<_> = std::env::args_os().skip(1).collect();
	let arguments = args
		.iter()
		.map(|value| value.as_os_str())
		.collect::<Vec<_>>();
	let mut output = io::stdout().lock();
	match arguments.as_slice() {
		[command] if *command == OsStr::new("db:table-schema") => {
			serde_json::to_writer_pretty(&mut output, &current_schema()?)?;
			writeln!(output)?;
		}
		[command, path, options @ ..] if *command == OsStr::new("db:table-plan") => {
			let (id, mode) = match options {
				[] => (None, ""),
				[flag] if *flag == "--retire" || *flag == "--drop-retired" => {
					(None, flag.to_str().unwrap())
				}
				[id] if !id.to_string_lossy().starts_with("--") => (Some(*id), ""),
				[id, flag] if *flag == "--retire" || *flag == "--drop-retired" => {
					(Some(*id), flag.to_str().unwrap())
				}
				_ => return Err(table_plan_usage().into()),
			};
			let previous: SchemaSnapshot = serde_json::from_slice(&std::fs::read(path)?)?;
			let desired = current_schema()?;
			let plan = match mode {
				"--retire" => SchemaPlan::retire(&previous, &desired)?,
				"--drop-retired" => {
					if previous.hash()? != desired.hash()? {
						return Err("finish the table design's schema edits before planning retirement cleanup".into());
					}
					let release = TableRelease::load(std::path::Path::new("."))?;
					SchemaPlan::drop_retired(&desired, &release.migration_set("notes_tables")?)?
				}
				_ => SchemaPlan::between(&previous, &desired)?,
			};
			let sql = plan.render_sql(MigrationPolicy::default());
			let artifact = match (sql.as_ref(), id) {
				(Ok(sql), Some(id)) if !sql.is_empty() => Some(TableMigrationArtifact::from_plan(
					&plan,
					&desired,
					id.to_str().ok_or("migration ID must be UTF-8")?,
					MigrationPolicy::default(),
				)?),
				_ => None,
			};
			serde_json::to_writer_pretty(
				&mut output,
				&json!({
					"snapshot": desired,
					"plan": plan,
					"sql": sql.as_ref().ok(),
					"artifact": artifact,
				}),
			)?;
			writeln!(output)?;
			sql?;
		}
		_ => return Err(table_plan_usage().into()),
	}
	Ok(())
}

/// Describes the offline planning and cleanup command syntax.
fn table_plan_usage() -> &'static str {
	"use db:table-schema or db:table-plan PREVIOUS_SNAPSHOT [MIGRATION_ID] [--retire|--drop-retired]"
}

/// Resolves the app's conventional table source directory, then validates the compiled schema.
fn current_schema() -> DemoResult<SchemaSnapshot> {
	let designs = FileTableDefinitionStore::new("db3/tables").definitions()?;
	let schema = table_schema(&designs)?;
	schema.validate()?;
	Ok(schema)
}
