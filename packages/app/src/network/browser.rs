//! Browser proxy credentials and the shared connection-level destination policy.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use rand::{RngCore, rngs::OsRng};
use serde::Serialize;
use subtle::ConstantTimeEq;
use tokio::net::TcpStream;
use url::Url;

use super::{NetworkError, assert_public_url, checked_addresses, normalized_hostname};

/// An exact browser origin selected by the application's trusted configuration.
#[derive(Clone)]
pub struct BrowserOrigin(url::Origin);

impl BrowserOrigin {
	/// Accepts an HTTP origin with no URL path, query or credentials.
	pub fn new(raw: &str, allow_private: bool) -> Result<Self, NetworkError> {
		let url = assert_public_url(raw, allow_private)?;
		if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
			return Err(NetworkError::InvalidUrl);
		}
		Ok(Self(url.origin()))
	}

	/// Refuses a destination from any other scheme, host or port.
	pub fn require(&self, url: &Url) -> Result<(), NetworkError> {
		if self.0 == url.origin() { Ok(()) } else { Err(NetworkError::Blocked) }
	}
}

/// Connection settings for one app-owned Chromium context.
#[derive(Clone, Serialize)]
pub struct BrowserProxySettings {
	pub server: String,
	pub bypass: String,
	pub username: String,
	pub password: String,
}

/// A fresh per-context credential for a loopback browser proxy.
pub struct BrowserProxyCredentials {
	settings: BrowserProxySettings,
	authorization: String,
}

impl BrowserProxyCredentials {
	/// Generates the credential only for a bound loopback endpoint.
	pub fn new(listener: SocketAddr) -> Result<Self, NetworkError> {
		if !listener.ip().is_loopback() || listener.port() == 0 {
			return Err(NetworkError::InvalidUrl);
		}
		let mut secret = [0; 32];
		OsRng
			.try_fill_bytes(&mut secret)
			.map_err(|_| NetworkError::Transport)?;
		let settings = BrowserProxySettings {
			server: format!("http://{listener}"),
			bypass: "<-loopback>".into(),
			username: "db3-browser".into(),
			password: hex::encode(secret),
		};
		let pair = format!("{}:{}", settings.username, settings.password);
		let authorization = format!("Basic {}", STANDARD.encode(pair));
		Ok(Self {
			settings,
			authorization,
		})
	}

	/// Returns settings for the trusted process that creates the browser context.
	pub fn settings(&self) -> &BrowserProxySettings {
		&self.settings
	}

	/// Checks one HTTP proxy authorization field against the owned credential.
	pub fn accepts(&self, header: &[u8]) -> bool {
		self.authorization.as_bytes().ct_eq(header).into()
	}
}

/// Validates a browser destination and connects to its checked addresses without resolving it again.
pub async fn connect_browser_destination(
	destination: &Url,
	allow_private: bool,
	timeout: Duration,
) -> Result<TcpStream, NetworkError> {
	let url = assert_public_url(destination.as_str(), allow_private)?;
	let host = normalized_hostname(url.host_str().ok_or(NetworkError::InvalidUrl)?);
	let port = url
		.port_or_known_default()
		.filter(|port| *port > 0)
		.ok_or(NetworkError::InvalidUrl)?;
	tokio::time::timeout(timeout, async {
		let addresses = match host.parse::<IpAddr>() {
			Ok(address) => vec![SocketAddr::new(address, port)],
			Err(_) => checked_addresses(&host, port, allow_private).await?,
		};
		for address in addresses {
			if let Ok(stream) = TcpStream::connect(address).await {
				return Ok(stream);
			}
		}
		Err(NetworkError::Transport)
	})
	.await
	.map_err(|_| NetworkError::Timeout)?
}
