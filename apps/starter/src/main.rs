//! One executable composition for web, concurrent workers and scheduled dispatch.

mod commands;
mod web;

use std::process::ExitCode;
use std::sync::Arc;

use db3_app::apps::Apps;
use db3_app::url::UrlOptions;
use db3_app::{App, AppOptions};

/// Shared trusted-console error result for the starter's process adapters.
pub(crate) type StarterResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Reports trusted console errors through Display and preserves domain exit status.
#[tokio::main]
async fn main() -> ExitCode {
	match run().await {
		Ok(code) => code,
		Err(error) => {
			eprintln!("{error}");
			ExitCode::FAILURE
		}
	}
}

/// Builds code metadata before opening resources and closes the shared host after every result.
async fn run() -> StarterResult<ExitCode> {
	let catalogue = Apps::new(vec![db3_example_hello::definition()?])?;
	let arguments: Vec<String> = std::env::args().skip(1).collect();
	if matches!(
		arguments.first().map(String::as_str),
		Some("commands" | "--help")
	) {
		commands::print_help(&catalogue)?;
		return Ok(ExitCode::SUCCESS);
	}
	let host = Arc::new(App::new(AppOptions {
		url: UrlOptions {
			local_port: Some(3001),
			..Default::default()
		},
		database_connections: Some(16),
		..Default::default()
	})?);
	let result = commands::run(Arc::clone(&host), catalogue, &arguments).await;
	let cleanup = host
		.close()
		.await
		.map_err(|error| std::io::Error::other(format!("application shutdown failed: {error:?}")));
	let code = result?;
	cleanup?;
	Ok(code)
}
