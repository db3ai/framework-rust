//! Maintains the installed framework's marked application instructions.

mod file;

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use file::{publish, read};

const START: &str = "<!-- @db3.ai/app:start -->";
const END: &str = "<!-- @db3.ai/app:end -->";
const TEMPLATE: &str = include_str!("AGENTS.template.md");
const INSTRUCTIONS: &str = include_str!("agent-instructions.md");
const USAGE: &str =
	"Usage: db3-agents [--target PATH] [--check | --update]\n       db3-agents --instructions";

struct Options {
	target: PathBuf,
	check: bool,
	update: bool,
}

/// Adds, verifies or refreshes framework guidance without starting an application.
pub fn run(directory: &Path, arguments: &[String], mut output: impl Write) -> io::Result<()> {
	if let [argument] = arguments {
		match argument.as_str() {
			"--help" | "-h" => return writeln!(output, "{USAGE}"),
			"--instructions" => return output.write_all(INSTRUCTIONS.as_bytes()),
			_ => {}
		}
	}
	let options = parse(arguments)?;
	let path = directory.join(options.target);
	let previous = read(&path)?;
	let bounds = markers(&previous.content)?;
	if options.check {
		if bounds.is_none() {
			return Err(io::Error::other(format!(
				"{} does not contain the @db3.ai/app instruction scaffold",
				path.display()
			)));
		}
		return writeln!(
			output,
			"{} contains the @db3.ai/app instruction scaffold.",
			path.display()
		);
	}
	let (updated, verb) = describe_change(&previous.content, bounds, options.update);
	if previous.content != updated {
		publish(&path, &previous, &updated)?;
	}
	writeln!(
		output,
		"{verb} the @db3.ai/app instructions in {}.",
		path.display()
	)
}

/// Parses scaffold options before reading the target file.
fn parse(arguments: &[String]) -> io::Result<Options> {
	let mut options = Options {
		target: "AGENTS.md".into(),
		check: false,
		update: false,
	};
	let mut arguments = arguments.iter().map(String::as_str);
	while let Some(argument) = arguments.next() {
		match argument {
			"--check" => options.check = true,
			"--update" => options.update = true,
			"--target" => {
				let target = arguments
					.next()
					.filter(|value| !value.is_empty() && !value.starts_with("--"))
					.ok_or_else(|| {
						io::Error::new(io::ErrorKind::InvalidInput, "--target requires a file path")
					})?;
				options.target = target.into();
			}
			_ => {
				return Err(io::Error::new(
					io::ErrorKind::InvalidInput,
					format!("unknown db3-agents option {argument:?}"),
				))
			}
		}
	}
	if options.check && options.update {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			"--check and --update cannot be used together",
		));
	}
	Ok(options)
}

/// Accepts one ordered framework block or an entirely unmanaged file.
fn markers(content: &str) -> io::Result<Option<(usize, usize)>> {
	let result = match (content.find(START), content.find(END)) {
		(None, None) => None,
		(Some(start), Some(end))
			if start < end
				&& content.matches(START).count() == 1
				&& content.matches(END).count() == 1 =>
		{
			Some((start, end + END.len()))
		}
		_ => {
			return Err(io::Error::new(
				io::ErrorKind::InvalidData,
				"framework markers must form one complete ordered block",
			))
		}
	};
	Ok(result)
}

/// Builds the next document while preserving app-owned bytes and line endings.
fn describe_change(
	content: &str,
	bounds: Option<(usize, usize)>,
	update: bool,
) -> (String, &'static str) {
	if bounds.is_some() && !update {
		return (content.to_owned(), "Found");
	}
	let newline = if content.contains("\r\n") {
		"\r\n"
	} else {
		"\n"
	};
	let block = TEMPLATE.replace('\n', newline);
	if let Some((start, end)) = bounds {
		return (
			format!(
				"{}{}{}",
				&content[..start],
				block.strip_suffix(newline).unwrap_or(&block),
				&content[end..]
			),
			"Updated",
		);
	}
	let blank = format!("{newline}{newline}");
	let separator = if content.is_empty() || content.ends_with(&blank) {
		""
	} else if content.ends_with(newline) {
		newline
	} else {
		&blank
	};
	(format!("{content}{separator}{block}"), "Added")
}
