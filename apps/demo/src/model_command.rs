//! Filesystem-only source generation for the compiled Notes model registry.

use std::io::{self, Write};

use db3_app::db::migrations::MakeModelMigrationOptions;
use db3_demo::{DemoApplication, DemoResult};

/// Prints the exact schema used by offline generation and release admission.
pub(super) fn snapshot() -> DemoResult {
	let mut output = io::stdout().lock();
	serde_json::to_writer_pretty(&mut output, &DemoApplication::model_snapshot()?)?;
	writeln!(output)?;
	Ok(())
}

/// Writes the reviewed artifact or prints the changes that need an authored migration.
pub(super) fn make() -> DemoResult {
	const HELP: &str = "db:make-migration [NAME] [--retire|--drop-retired|--unique-indexes]";
	let arguments: Vec<_> = std::env::args().skip(2).collect();
	generate(None, &arguments, HELP)
}

pub(super) const APP_HELP: &str =
	"apps:make-migration APP [NAME] [--retire|--drop-retired|--unique-indexes]";

/// Generates a local feature migration without opening a database.
pub(super) fn make_app() -> DemoResult {
	let arguments: Vec<_> = std::env::args().skip(2).collect();
	if arguments.as_slice() == ["--help"] {
		println!("{APP_HELP}");
		return Ok(());
	}
	let (id, flags) = arguments
		.split_first()
		.filter(|(id, _)| !id.is_empty() && !id.starts_with('-'))
		.ok_or(APP_HELP)?;
	generate(Some(id), flags, APP_HELP)
}

/// Shares argument parsing and the JSON result between host and feature generation.
fn generate(app: Option<&str>, arguments: &[String], help: &str) -> DemoResult {
	let environment = std::env::var("NODE_ENV").unwrap_or_default();
	let mut options = MakeModelMigrationOptions {
		environment: &environment,
		..Default::default()
	};
	for argument in arguments {
		match argument.as_str() {
			"--help" => {
				println!("{help}");
				return Ok(());
			}
			"--retire" => options.retire = true,
			"--drop-retired" => options.drop_retired = true,
			"--unique-indexes" => options.unique_indexes = true,
			name if options.name.is_none() && !name.starts_with('-') && !name.is_empty() => {
				options.name = Some(name)
			}
			_ => return Err(help.into()),
		}
	}
	let result = if let Some(app) = app {
		DemoApplication::make_app_migration(app, options)?
	} else {
		DemoApplication::model_migration_source()?
			.make(&DemoApplication::model_snapshot()?, options)?
	};
	let mut output = io::stdout().lock();
	serde_json::to_writer(&mut output, &result)?;
	writeln!(output)?;
	if result.blocked && app.is_none() {
		return Err("model changes require an authored migration".into());
	}
	Ok(())
}
