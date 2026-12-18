//! Explicit async Rust command/model console with persistent JSON bindings.

use futures_util::FutureExt;
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::*;
use crate::db::Model;
use crate::App;

/// One console evaluation result, with explicit exit ownership and safe JSON presentation.
#[derive(Clone, Debug)]
pub struct ReplOutput {
	pub exit: bool,
	pub value: Value,
}
/// Persistent console state; it does not pretend compiled Rust values are JavaScript objects.
pub struct ReplSession {
	app: Arc<App>,
	commands: CommandRegistry,
	models: BTreeMap<String, Arc<Model>>,
	bindings: BTreeMap<String, Value>,
	defaults: BTreeMap<String, Value>,
}
impl ReplSession {
	/// Creates one console over a caller-owned host and validates model names before accepting input.
	pub fn new(
		app: Arc<App>,
		commands: CommandRegistry,
		models: Vec<(String, Arc<Model>)>,
		values: BTreeMap<String, Value>,
	) -> Result<Self, CommandError> {
		let mut registry = BTreeMap::new();
		for (name, model) in models {
			if !binding_name(&name)
				|| matches!(name.as_str(), "app" | "models")
				|| registry.insert(name, model).is_some()
			{
				return Err(CommandError::Definition(
					"duplicate or reserved REPL model name".into(),
				));
			}
		}
		if values.keys().any(|name| {
			!binding_name(name)
				|| matches!(name.as_str(), "app" | "models")
				|| registry.contains_key(name)
		}) {
			return Err(CommandError::Definition(
				"invalid or reserved REPL value name".into(),
			));
		}
		let mut defaults = values;
		defaults.insert(
			"app".into(),
			serde_json::json!({"directory":app.directory()}),
		);
		defaults.insert("models".into(),Value::Object(registry.iter().map(|(name,model)|(name.clone(),serde_json::json!({"table":model.table(),"primaryKey":model.primary_key(),"fields":model.fields().iter().map(|field|field.name.clone()).collect::<Vec<_>>()}))).collect()));
		for (name, model) in &registry {
			defaults.insert(
				name.clone(),
				serde_json::json!({"table":model.table(),"primaryKey":model.primary_key()}),
			);
		}
		Ok(Self {
			app,
			commands,
			models: registry,
			bindings: defaults.clone(),
			defaults,
		})
	}
	/// Evaluates one command-console expression while retaining JSON values between inputs.
	///
	/// `.call` runs a registered async service operation. `.query` reads a registered
	/// model. JSON `let name = value` and dotted binding reads persist until `.clear`.
	pub async fn evaluate(&mut self, input: &str) -> Result<ReplOutput, CommandError> {
		let input = input.trim();
		let value = if input == ".exit" {
			return Ok(ReplOutput {
				exit: true,
				value: Value::Null,
			});
		} else if input == ".help" {
			Value::String(".call <command> [args/options]; .query <Model> [limit]; let name = <JSON>; name.path; .clear; .exit".into())
		} else if input == ".clear" {
			self.bindings = self.defaults.clone();
			Value::Null
		} else if let Some(rest) = input.strip_prefix(".call ") {
			let arguments = tokenize(rest)?;
			let (name, arguments) = arguments
				.split_first()
				.ok_or_else(|| CommandError::Arguments("command name is required".into()))?;
			self.commands
				.execute(name, arguments, Arc::clone(&self.app))
				.await?
				.value
		} else if let Some(rest) = input.strip_prefix(".query ") {
			let values = tokenize(rest)?;
			let name = values
				.first()
				.ok_or_else(|| CommandError::Arguments("model name is required".into()))?;
			if values.len() > 2 {
				return Err(CommandError::Arguments(
					"query expects model and optional limit".into(),
				));
			}
			let limit = values.get(1).map_or(Ok(25), |value| {
				value
					.parse::<u32>()
					.map_err(|_| CommandError::Arguments("query limit must be an integer".into()))
			})?;
			if limit == 0 || limit > 100 {
				return Err(CommandError::Arguments(
					"query limit must be 1 to 100".into(),
				));
			}
			let model = self
				.models
				.get(name)
				.ok_or_else(|| CommandError::Arguments("unknown registered model".into()))?;
			let database = self
				.app
				.db()
				.await
				.map_err(|_| CommandError::Execution("database is unavailable".into()))?;
			let records = model
				.query(&database)
				.limit(limit)
				.all()
				.await
				.map_err(|_| CommandError::Execution("model query failed".into()))?;
			Value::Array(records.into_iter().map(|record| record.to_json()).collect())
		} else if let Some(rest) = input.strip_prefix("let ") {
			let (name, value) = rest.split_once('=').ok_or_else(|| {
				CommandError::Arguments("binding requires JSON assignment".into())
			})?;
			let name = name.trim();
			if !binding_name(name) || self.defaults.contains_key(name) {
				return Err(CommandError::Arguments(
					"binding name is invalid or reserved".into(),
				));
			}
			let value: Value = serde_json::from_str(value.trim().trim_end_matches(';'))
				.map_err(|_| CommandError::Arguments("binding requires a JSON value".into()))?;
			self.bindings.insert(name.into(), value.clone());
			value
		} else if input.is_empty() {
			Value::Null
		} else {
			let mut path = input.split('.');
			let first = path.next().unwrap_or("");
			if let Some(mut value) = self.bindings.get(first).cloned() {
				for segment in path {
					value = value.get(segment).cloned().ok_or_else(|| {
						CommandError::Arguments("unknown binding property".into())
					})?;
				}
				value
			} else {
				serde_json::from_str(input).map_err(|_| {
					CommandError::Arguments("unknown console binding; use .help".into())
				})?
			}
		};
		Ok(ReplOutput { exit: false, value })
	}
}

/// Runs one caller-owned console until explicit exit, EOF, cancellation or stream failure.
pub async fn run_repl<R, W>(
	session: &mut ReplSession,
	reader: &mut R,
	writer: &mut W,
	signal: crate::queue::Cancellation,
) -> Result<(), CommandError>
where
	R: AsyncBufRead + Unpin,
	W: AsyncWrite + Unpin,
{
	loop {
		writer
			.write_all(b"db3> ")
			.await
			.map_err(|_| CommandError::Execution("console output failed".into()))?;
		writer
			.flush()
			.await
			.map_err(|_| CommandError::Execution("console output failed".into()))?;
		let mut bytes = vec![];
		let mut limited = (&mut *reader).take(65_537);
		let count = tokio::select! {_ = signal.cancelled()=>break,result=limited.read_until(b'\n',&mut bytes)=>result.map_err(|_|CommandError::Execution("console input failed".into()))?};
		if count == 0 {
			break;
		}
		if bytes.len() > 65_536 {
			return Err(CommandError::Arguments(
				"console input exceeds 64 KiB".into(),
			));
		}
		let input = std::str::from_utf8(&bytes)
			.map_err(|_| CommandError::Arguments("console input must be UTF-8".into()))?;
		let result = session.evaluate(input).await;
		let output = match result {
			Ok(output) if output.exit => break,
			Ok(output) => output.value.to_string(),
			Err(error) => error.to_string(),
		};
		writer
			.write_all(format!("{output}\n").as_bytes())
			.await
			.map_err(|_| CommandError::Execution("console output failed".into()))?;
	}
	Ok(())
}

impl Cli {
	/// Runs a terminal-aware invocation, selecting the interactive console only when requested.
	pub async fn run_terminal<R, W>(
		&self,
		arguments: &[String],
		reader: &mut R,
		writer: &mut W,
		models: Vec<(String, Arc<Model>)>,
		values: BTreeMap<String, Value>,
		signal: crate::queue::Cancellation,
	) -> CliResult
	where
		R: AsyncBufRead + Unpin,
		W: AsyncWrite + Unpin,
	{
		if arguments.first().is_some_and(|name| name == "repl")
			&& !self.registry.contains("repl")
			&& arguments.len() == 1
		{
			return match self
				.run_repl_owned(reader, writer, models, values, signal)
				.await
			{
				Ok(()) => CliResult {
					exit_code: 0,
					output: vec![],
					errors: vec![],
				},
				Err(error) => CliResult {
					exit_code: 1,
					output: vec![],
					errors: vec![error.to_string()],
				},
			};
		}
		self.run_with_signal(arguments, signal).await
	}

	/// Runs an interactive console with one lazily created host, always closing it after stream completion.
	pub async fn run_repl_owned<R, W>(
		&self,
		reader: &mut R,
		writer: &mut W,
		models: Vec<(String, Arc<Model>)>,
		values: BTreeMap<String, Value>,
		signal: crate::queue::Cancellation,
	) -> Result<(), CommandError>
	where
		R: AsyncBufRead + Unpin,
		W: AsyncWrite + Unpin,
	{
		let factory = self.factory.as_ref().ok_or_else(|| {
			CommandError::Execution("console requires an application factory".into())
		})?;
		let app = factory().await?;
		let result = AssertUnwindSafe(async {
			let mut session =
				ReplSession::new(Arc::clone(&app), self.registry.clone(), models, values)?;
			run_repl(&mut session, reader, writer, signal).await
		})
		.catch_unwind()
		.await
		.unwrap_or_else(|_| Err(CommandError::Execution("console evaluator panicked".into())));
		let closed = AssertUnwindSafe(app.close())
			.catch_unwind()
			.await
			.map_err(|_| CommandError::Execution("application shutdown panicked".into()))?
			.map_err(|_| CommandError::Execution("application shutdown failed".into()));
		result.and(closed)
	}
}

/// Tokenizes command-console arguments without ever invoking a shell or command substitution.
pub fn tokenize(input: &str) -> Result<Vec<String>, CommandError> {
	let mut values = vec![];
	let mut current = String::new();
	let mut quote = None;
	let mut escaped = false;
	let mut started = false;
	for character in input.chars() {
		if escaped {
			current.push(character);
			escaped = false;
			started = true;
			continue;
		}
		if character == '\\' && quote != Some('\'') {
			escaped = true;
			started = true;
			continue;
		}
		if let Some(expected) = quote {
			if character == expected {
				quote = None;
			} else {
				current.push(character);
			}
			started = true;
			continue;
		}
		if matches!(character, '\'' | '"') {
			quote = Some(character);
			started = true;
		} else if character.is_whitespace() {
			if started {
				values.push(std::mem::take(&mut current));
				started = false;
			}
		} else {
			current.push(character);
			started = true;
		}
	}
	if escaped || quote.is_some() {
		return Err(CommandError::Arguments(
			"unterminated quoted console argument".into(),
		));
	}
	if started {
		values.push(current);
	}
	Ok(values)
}
/// Accepts compiled-model and persistent-value binding names without interpreting property paths.
fn binding_name(input: &str) -> bool {
	let mut bytes = input.bytes();
	bytes
		.next()
		.is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
