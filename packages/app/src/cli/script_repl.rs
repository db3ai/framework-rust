//! Executes requests from the developer terminal against one native application.

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

use crate::db::{Database, Model};

mod model;

const TERMINAL: &str = include_str!("script_terminal.mjs");

/// An app-owned service function that exchanges JSON with the scripting context.
pub type ScriptMethod =
	Arc<dyn Fn(Value) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send>> + Send + Sync>;

/// App context exposed by the terminal's native worker. The caller owns the database's shutdown.
pub struct ScriptConsole {
	/// Directory presented by `app().directory`.
	pub directory: String,
	/// Live app database, shared by model queries and record writes.
	pub database: Database,
	/// Model constructors available by name and through `models`.
	pub models: BTreeMap<String, Arc<Model>>,
	/// Additional trusted app operations reachable through `app().call()`.
	pub methods: BTreeMap<String, ScriptMethod>,
}

#[derive(Deserialize)]
struct Request {
	id: u64,
	action: String,
	#[serde(default)]
	model: String,
	#[serde(default)]
	name: String,
	#[serde(default)]
	data: Value,
	#[serde(default)]
	result: String,
	key: Option<Value>,
	#[serde(default)]
	values: BTreeMap<String, Value>,
	#[serde(default, rename = "where")]
	filters: Vec<Filter>,
	#[serde(default)]
	order: Vec<Order>,
	limit: Option<u32>,
}

#[derive(Deserialize)]
struct Filter {
	field: String,
	value: Value,
}

#[derive(Deserialize)]
struct Order {
	field: String,
	direction: String,
}

#[derive(Serialize)]
struct Response {
	id: u64,
	value: Value,
	#[serde(skip_serializing_if = "Option::is_none")]
	error: Option<String>,
}

/// Selects the Node terminal only for `repl`. It runs this executable as its native app worker.
pub fn launch_script_repl() -> io::Result<()> {
	let mut command = Command::new("node");
	command
		.args(["--input-type=module", "--eval", TERMINAL, "--"])
		.arg(std::env::current_exe()?);
	launch(command)
}

#[cfg(unix)]
/// Replaces the prelude on Unix so the session needs only a terminal and its native app process.
fn launch(mut command: Command) -> io::Result<()> {
	use std::os::unix::process::CommandExt;
	let error = command.exec();
	Err(io::Error::new(
		error.kind(),
		format!("db3 repl requires Node.js on PATH: {error}"),
	))
}

#[cfg(not(unix))]
/// Inherits the current terminal and waits for the evaluator to finish.
fn launch(mut command: Command) -> io::Result<()> {
	let status = command.status().map_err(|error| {
		io::Error::new(
			error.kind(),
			format!("db3 repl requires Node.js on PATH: {error}"),
		)
	})?;
	if status.success() {
		Ok(())
	} else {
		Err(io::Error::other(format!("db3 repl exited with {status}")))
	}
}

impl ScriptConsole {
	/// Serves one request at a time over the owned terminal transport until EOF.
	pub async fn serve<R: AsyncBufRead + Unpin, W: AsyncWrite + Unpin>(
		&self,
		mut reader: R,
		mut writer: W,
	) -> io::Result<()> {
		for name in self.models.keys() {
			if !model_name(name) || matches!(name.as_str(), "app" | "models") {
				return Err(io::Error::other(format!(
					"invalid or reserved console model name {name:?}"
				)));
			}
		}
		loop {
			let mut line = Vec::new();
			let size = reader.read_until(b'\n', &mut line).await?;
			if size == 0 {
				return Ok(());
			}
			let request: Request = serde_json::from_slice(&line).map_err(io::Error::other)?;
			let id = request.id;
			let result = self.execute(request).await;
			let reply = match result {
				Ok(value) => Response {
					id,
					value,
					error: None,
				},
				Err(error) => Response {
					id,
					value: Value::Null,
					error: Some(error),
				},
			};
			writer
				.write_all(&serde_json::to_vec(&reply).map_err(io::Error::other)?)
				.await?;
			writer.write_all(b"\n").await?;
			writer.flush().await?;
		}
	}

	/// Routes an operation only to code-owned models and registered app functions.
	async fn execute(&self, request: Request) -> Result<Value, String> {
		match request.action.as_str() {
			"describe" => {
				let models: BTreeMap<_, _> = self
					.models
					.iter()
					.map(|(name, model)| (name, json!({"primaryKey":model.primary_key()})))
					.collect();
				Ok(json!({"directory":self.directory,"models":models}))
			}
			"call" => {
				self.methods
					.get(&request.name)
					.ok_or_else(|| format!("unknown app console method {:?}", request.name))?(
					request.data
				)
				.await
			}
			"query" | "save" => {
				let model = self
					.models
					.get(&request.model)
					.ok_or_else(|| format!("unknown console model {:?}", request.model))?;
				if request.action == "save" {
					model::save(model, &self.database, request).await
				} else {
					model::query(model, &self.database, request).await
				}
			}
			_ => Err(format!("unknown console operation {:?}", request.action)),
		}
	}
}

/// Validates a model name before JavaScript exposes it as a binding.
fn model_name(name: &str) -> bool {
	let mut bytes = name.bytes();
	bytes
		.next()
		.is_some_and(|byte| byte.is_ascii_alphabetic() || matches!(byte, b'_' | b'$'))
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
}
