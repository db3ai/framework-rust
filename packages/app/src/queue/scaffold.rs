//! Queue job source generation for CLI and editor integrations.

use crate::cli::{CommandDefinition, CommandError, CommandOutput};
use cap_std::{
	ambient_authority,
	fs::{Dir, OpenOptions},
};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Application source root and PascalCase name for a versioned job.
pub struct CreateJobOptions<'a> {
	/// Root containing the application's Rust source tree.
	pub app_directory: &'a Path,
	/// Job's type name ending in Job.
	pub name: &'a str,
}

/// Published file and rendered source for an editor.
pub struct CreatedJob {
	pub path: PathBuf,
	pub source: String,
}

/// Previews a job with a typed message payload and a handler that requires implementation.
pub fn job_template(name: &str) -> io::Result<String> {
	if name.len() <= "Job".len()
		|| !name.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
		|| !name.ends_with("Job")
		|| !name.bytes().all(|byte| byte.is_ascii_alphanumeric())
	{
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			"use a PascalCase name ending in Job, such as GenerateReportJob",
		));
	}
	Ok(JOB_SOURCE
		.replace("__JOB_NAME__", name)
		.replace("__JOB_ID__", &job_filename(name)))
}

/// Publishes a complete module under src/jobs without replacing a prior file.
pub fn create_job(options: CreateJobOptions<'_>) -> io::Result<CreatedJob> {
	let source = job_template(options.name)?;
	let directory = options.app_directory.canonicalize()?;
	let root = Dir::open_ambient_dir(&directory, ambient_authority())?;
	let jobs = Path::new("src/jobs");
	root.create_dir_all(jobs)?;
	let path = jobs.join(format!("{}.rs", job_filename(options.name)));
	let temporary = jobs.join(format!(".job-{}", ulid::Ulid::new()));
	let mut handle = root.open_with(&temporary, OpenOptions::new().write(true).create_new(true))?;
	let result = (|| {
		handle.write_all(source.as_bytes())?;
		drop(handle);
		root.hard_link(&temporary, &root, &path)
	})();
	let _ = root.remove_file(&temporary);
	result?;
	Ok(CreatedJob {
		path: directory.join(path),
		source,
	})
}

/// Registers the file generator as a standalone command without an app factory.
pub fn make_job_command() -> Result<CommandDefinition, CommandError> {
	CommandDefinition::standalone(
		"queue:make-job",
		"Create a job under src/jobs.",
		|context| async move {
			let job = create_job(CreateJobOptions {
				app_directory: &context.directory,
				name: &context.arguments["name"],
			})
			.map_err(|error| CommandError::Execution(error.to_string()))?;
			Ok(CommandOutput::success(format!(
				"Created {}\nImplement the handler, then register the job in your application.",
				job.path.display()
			)))
		},
	)?
	.argument("name", true)
}

/// Converts a validated PascalCase name to a Rust module and app job name.
fn job_filename(name: &str) -> String {
	let bytes = name.as_bytes();
	let mut result = String::new();
	for (index, &byte) in bytes.iter().enumerate() {
		if byte.is_ascii_uppercase()
			&& index > 0
			&& (!bytes[index - 1].is_ascii_uppercase()
				|| bytes.get(index + 1).is_some_and(u8::is_ascii_lowercase))
		{
			result.push('_');
		}
		result.push(char::from(byte.to_ascii_lowercase()));
	}
	result
}

const JOB_SOURCE: &str = r#"use db3_app::apps::JobDefinition;
use db3_app::queue::{JobContext, JobOutcome};
use serde_json::Value;

/// Data persisted with each delivery.
pub struct __JOB_NAME__Data {
	pub message: String,
}

/// Validates a payload before dispatch or restored execution.
pub fn parse_data(raw: &Value) -> Result<__JOB_NAME__Data, String> {
	let message = raw
		.get("message")
		.and_then(Value::as_str)
		.filter(|value| {
			!value
				.trim_matches(|character: char| {
					character == '\u{feff}' || character.is_whitespace() && character != '\u{0085}'
				})
				.is_empty()
		})
		.ok_or_else(|| "__JOB_NAME__ requires a message.".to_owned())?;
	Ok(__JOB_NAME__Data { message: message.to_owned() })
}

/// Supplies this versioned job to the application's catalogue.
pub fn definition() -> JobDefinition {
	JobDefinition::new("__JOB_ID__", 1).handle(handle)
}

/// Processes one delivery; keep external effects safe to retry.
async fn handle(context: JobContext) -> JobOutcome {
	let _data = match parse_data(&context.delivery.record.data) {
		Ok(data) => data,
		Err(reason) => return JobOutcome::Retry(reason),
	};
	JobOutcome::Retry("Implement __JOB_NAME__ handler before dispatching this job.".into())
}
"#;
