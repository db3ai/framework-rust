//! Explicit in-app messages and named events addressed to persisted application users.

mod delivery;
mod message;

pub use message::{Action, Message};

use reqwest::{Certificate, Client, ClientBuilder, Response};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};
use std::fmt;
use std::future::Future;
use std::time::Duration;

const ORIGIN: &str = "https://api.intercom.io";

/// Supplies server-side credentials and an optional duration in whole milliseconds.
#[derive(Clone, Default)]
pub struct Options {
	/// Authorizes delivery through the fixed Intercom API.
	pub access_token: String,
	/// Identifies the teammate who sends a direct Messenger message.
	pub admin_id: Option<String>,
	/// Bounds contact resolution and submission together, with a ten-second default.
	pub timeout_ms: Option<u64>,
}

/// Text and numeric fields available to an event-triggered message.
pub type Metadata = Map<String, Value>;

/// Identifies a direct message accepted by the provider.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Acceptance {
	/// The provider-issued message ID.
	pub id: String,
}

/// Validation and delivery failures safe to report without including a provider response body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
	/// The application supplied invalid input or configuration.
	Invalid(&'static str),
	/// The provider refused an operation with an HTTP status.
	Delivery {
		/// The operation that was refused.
		operation: &'static str,
		/// The HTTP status from the fixed API origin.
		status: u16,
	},
	/// The complete delivery exceeded its deadline.
	Timeout,
	/// A request failed before an accepted provider response was available.
	Transport,
	/// The provider instructed the client to follow a redirect.
	Redirect,
	/// The provider returned malformed JSON.
	InvalidResponse,
}

impl fmt::Display for Error {
	/// Formats a diagnostic that excludes provider response bodies and credentials.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Invalid(message) => formatter.write_str(message),
			Self::Delivery { operation, status } => {
				write!(formatter, "Intercom {operation} failed ({status}).")
			}
			Self::Timeout => formatter.write_str("Intercom notification delivery timed out."),
			Self::Transport => formatter.write_str("Intercom request failed."),
			Self::Redirect => formatter.write_str("Intercom attempted a redirect."),
			Self::InvalidResponse => formatter.write_str("Intercom returned an invalid response."),
		}
	}
}

impl std::error::Error for Error {}

/// Sends events and direct Messenger messages through the fixed Intercom API.
pub struct Notifications {
	options: Options,
	client: Client,
	timeout: Duration,
}

impl Notifications {
	/// Constructs an idle server client. Deliveries check that their credentials are present.
	pub fn new(options: Options) -> Result<Self, Error> {
		Self::build(options, Client::builder())
	}

	/// Adds a trusted TLS root for hosts that verify the same Intercom origin through a private proxy.
	pub fn with_extra_ca(options: Options, certificate_pem: &[u8]) -> Result<Self, Error> {
		let certificate = Certificate::from_pem(certificate_pem)
			.map_err(|_| Error::Invalid("Intercom requires a valid TLS root certificate."))?;
		Self::build(options, Client::builder().add_root_certificate(certificate))
	}

	/// Validates the configured deadline and sets a redirect policy before the first request.
	fn build(options: Options, builder: ClientBuilder) -> Result<Self, Error> {
		let timeout = options.timeout_ms.unwrap_or(10_000);
		if !(1..=30_000).contains(&timeout) {
			return Err(Error::Invalid(
				"Intercom timeout must be between 1 and 30000 milliseconds.",
			));
		}
		let client = builder
			.redirect(reqwest::redirect::Policy::none())
			.build()
			.map_err(|_| Error::Transport)?;
		Ok(Self {
			options,
			client,
			timeout: Duration::from_millis(timeout),
		})
	}

	/// Applies one deadline to all contact operations and the final submission.
	async fn deliver<T>(
		&self,
		delivery: impl Future<Output = Result<T, Error>>,
	) -> Result<T, Error> {
		tokio::time::timeout(self.timeout, delivery)
			.await
			.map_err(|_| Error::Timeout)?
	}

	/// Sends one JSON request and refuses to follow any redirect from the fixed origin.
	async fn request(&self, path: &str, body: &impl Serialize) -> Result<Response, Error> {
		let response = self
			.client
			.post(format!("{ORIGIN}{path}"))
			.bearer_auth(&self.options.access_token)
			.header("Intercom-Version", "2.14")
			.json(body)
			.send()
			.await
			.map_err(|_| Error::Transport)?;
		if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
			return Err(Error::Redirect);
		}
		Ok(response)
	}
}

/// Preserves a provider refusal's operation and status without reading its response body.
fn accepted(response: Response, operation: &'static str) -> Result<Response, Error> {
	if response.status().is_success() {
		return Ok(response);
	}
	Err(Error::Delivery {
		operation,
		status: response.status().as_u16(),
	})
}

/// Reads JSON from an accepted response without returning unsafe parsing diagnostics.
async fn accepted_json<T: DeserializeOwned>(
	response: Response,
	operation: &'static str,
) -> Result<T, Error> {
	accepted(response, operation)?
		.json()
		.await
		.map_err(|_| Error::InvalidResponse)
}
