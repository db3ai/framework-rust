//! Guarded outbound HTTP and reverse proxy configuration inspection.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{
	HeaderMap, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, LOCATION, PROXY_AUTHORIZATION,
};
use reqwest::{Method, StatusCode, Url};

mod nginx;
pub use nginx::{parse_nginx_routes, upstream_role, NginxLocation, NginxRoutes, NginxServer, NginxUpstreamRole};

/// Safe destination-policy and transport failures without URL credentials or response bodies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NetworkError {
	/// Only absolute HTTP(S) URLs without credentials are accepted.
	InvalidUrl,
	/// The hostname or address is local, private, or reserved.
	Blocked,
	/// A redirect exceeded the configured hop budget.
	RedirectLimit,
	/// Decoded bytes exceeded the configured response budget.
	BodyLimit,
	/// The complete request, including redirects/body consumption, exceeded its deadline.
	Timeout,
	/// DNS, connection, TLS or body transport failed.
	Transport,
}

impl std::fmt::Display for NetworkError {
	/// Formats a user-safe failure without attacker-controlled URL data.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::InvalidUrl => "invalid outbound HTTP URL",
			Self::Blocked => "outbound destination is private or reserved",
			Self::RedirectLimit => "outbound redirect limit exceeded",
			Self::BodyLimit => "outbound response exceeds its byte limit",
			Self::Timeout => "outbound request deadline exceeded",
			Self::Transport => "outbound network request failed",
		})
	}
}

impl std::error::Error for NetworkError {}

/// Application-controlled destination and resource policy, never populated from request input.
#[derive(Clone, Debug)]
pub struct NetworkOptions {
	/// Permit private addresses for trusted local-development configuration.
	pub allow_private: bool,
	/// Follow at most this many redirects; zero returns a redirect-limit error.
	pub max_redirects: usize,
	/// Return the first redirect unchanged instead of following it.
	pub manual_redirects: bool,
	/// Deadline for the entire operation, including every hop and response body.
	pub timeout: Duration,
	/// Maximum retained decoded body bytes.
	pub max_response_bytes: usize,
}

impl Default for NetworkOptions {
	/// Uses public-only destinations, four redirects,30 seconds and8 MiB of body data.
	fn default() -> Self {
		Self {
			allow_private: false,
			max_redirects: 4,
			manual_redirects: false,
			timeout: Duration::from_secs(30),
			max_response_bytes: 8 * 1024 * 1024,
		}
	}
}

/// An outbound request whose method, headers and optional body survive safe redirects.
#[derive(Clone, Debug)]
pub struct GuardedRequest {
	pub url: String,
	pub method: Method,
	pub headers: HeaderMap,
	pub body: Option<Vec<u8>>,
}

impl GuardedRequest {
	/// Creates an ordinary GET request with no credentials or request body.
	pub fn get(url: impl Into<String>) -> Self {
		Self {
			url: url.into(),
			method: Method::GET,
			headers: HeaderMap::new(),
			body: None,
		}
	}
}

/// Fully consumed, byte-bounded response with its final validated URL.
#[derive(Debug)]
pub struct GuardedResponse {
	pub status: StatusCode,
	pub headers: HeaderMap,
	pub body: Vec<u8>,
	pub final_url: Url,
}

impl GuardedResponse {
	/// Decodes UTF-8 only after the body budget has been enforced.
	pub fn text(&self) -> Result<&str, NetworkError> {
		std::str::from_utf8(&self.body).map_err(|_| NetworkError::Transport)
	}
}

/// Header-complete guarded response whose decoded body retains the original request deadline and byte ceiling.
#[derive(Debug)]
pub struct GuardedStreamResponse {
	pub status: StatusCode,
	pub headers: HeaderMap,
	pub final_url: Url,
	response: Option<reqwest::Response>,
	deadline: tokio::time::Instant,
	maximum: usize,
	used: usize,
}
impl GuardedStreamResponse {
	/// Tightens a content-type-specific limit after headers without granting another body allowance or extending the deadline.
	pub fn limit(&mut self, maximum: usize) -> Result<(), NetworkError> {
		self.maximum = self.maximum.min(maximum);
		if self.maximum == 0
			|| self.used > self.maximum
			|| self
				.response
				.as_ref()
				.and_then(reqwest::Response::content_length)
				.is_some_and(|length| length > self.maximum as u64)
		{
			self.response.take();
			return Err(NetworkError::BodyLimit);
		}
		Ok(())
	}
	/// Reads one decoded chunk; errors and exhaustion close this response and cannot leave an unbounded background body reader.
	pub async fn chunk(&mut self) -> Result<Option<Vec<u8>>, NetworkError> {
		let Some(response) = self.response.as_mut() else {
			return Ok(None);
		};
		if tokio::time::Instant::now() >= self.deadline {
			self.response.take();
			return Err(NetworkError::Timeout);
		}
		let chunk = match tokio::time::timeout_at(self.deadline, response.chunk()).await {
			Ok(Ok(chunk)) => chunk,
			Ok(Err(error)) => {
				self.response.take();
				return Err(classify_transport(error));
			}
			Err(_) => {
				self.response.take();
				return Err(NetworkError::Timeout);
			}
		};
		let Some(chunk) = chunk else {
			self.response.take();
			return Ok(None);
		};
		if chunk.len() > self.maximum.saturating_sub(self.used) {
			self.response.take();
			return Err(NetworkError::BodyLimit);
		}
		self.used += chunk.len();
		Ok(Some(chunk.to_vec()))
	}
	/// Copies directly to caller-owned storage while bounding decoded bytes and slow destination writes by the same total deadline.
	pub async fn copy_to<W: AsyncWrite + Unpin>(
		&mut self,
		writer: &mut W,
	) -> Result<u64, NetworkError> {
		let start = self.used;
		while let Some(chunk) = self.chunk().await? {
			match tokio::time::timeout_at(self.deadline, writer.write_all(&chunk)).await {
				Ok(Ok(())) => {}
				Ok(Err(_)) => {
					self.response.take();
					return Err(NetworkError::Transport);
				}
				Err(_) => {
					self.response.take();
					return Err(NetworkError::Timeout);
				}
			}
		}
		Ok((self.used - start) as u64)
	}
	/// Collects only a caller-approved bounded body; large PDF consumers can use copy_to instead.
	pub async fn read_all(mut self) -> Result<Vec<u8>, NetworkError> {
		let mut output = vec![];
		while let Some(chunk) = self.chunk().await? {
			output.extend_from_slice(&chunk);
		}
		Ok(output)
	}
}

/// Shared connection pool whose actual socket resolver applies the destination policy.
#[derive(Clone)]
pub struct GuardedClient {
	options: NetworkOptions,
	client: reqwest::Client,
	allowed_origin: Option<Url>,
}

impl GuardedClient {
	/// Builds a TLS-verifying client with environment proxies and automatic redirects disabled.
	pub fn new(options: NetworkOptions) -> Result<Self, NetworkError> {
		if options.timeout.is_zero() || options.max_response_bytes == 0 {
			return Err(NetworkError::InvalidUrl);
		}
		let client = reqwest::Client::builder()
			.no_proxy()
			.redirect(reqwest::redirect::Policy::none())
			.dns_resolver(Arc::new(PublicResolver {
				allow_private: options.allow_private,
			}))
			.timeout(options.timeout)
			.build()
			.map_err(|_| NetworkError::Transport)?;
		Ok(Self { options, client, allowed_origin: None })
	}
	/// Restricts each request hop to one exact origin selected by trusted configuration.
	pub fn with_origin(mut self, raw: &str) -> Result<Self, NetworkError> {
		let url = assert_public_url(raw, self.options.allow_private)?;
		if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
			return Err(NetworkError::InvalidUrl);
		}
		self.allowed_origin = Some(url);
		Ok(self)
	}
	/// Executes safe redirect handling and bounds bytes under one operation-wide deadline.
	pub async fn fetch(&self, request: GuardedRequest) -> Result<GuardedResponse, NetworkError> {
		let response = self.fetch_stream(request).await?;
		let status = response.status;
		let headers = response.headers.clone();
		let final_url = response.final_url.clone();
		let body = response.read_all().await?;
		Ok(GuardedResponse {
			status,
			headers,
			body,
			final_url,
		})
	}
	/// Reads only a decoded prefix under the original socket/redirect deadline, then cancels the representation even when its advertised size is larger.
	pub async fn fetch_prefix(
		&self,
		request: GuardedRequest,
		maximum: usize,
	) -> Result<GuardedResponse, NetworkError> {
		if maximum == 0 || maximum > self.options.max_response_bytes {
			return Err(NetworkError::InvalidUrl);
		}
		let deadline = tokio::time::Instant::now() + self.options.timeout;
		let (mut response, final_url) = tokio::time::timeout_at(deadline, self.open(request))
			.await
			.map_err(|_| NetworkError::Timeout)??;
		let status = response.status();
		let headers = response.headers().clone();
		let mut body = Vec::new();
		while body.len() < maximum {
			let chunk = tokio::time::timeout_at(deadline, response.chunk())
				.await
				.map_err(|_| NetworkError::Timeout)?
				.map_err(|_| NetworkError::Transport)?;
			let Some(chunk) = chunk else {
				break;
			};
			let remaining = maximum - body.len();
			body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
		}
		drop(response);
		Ok(GuardedResponse {
			status,
			headers,
			final_url,
			body,
		})
	}
	/// Opens a response under the same connect-time resolver, redirect rules, decoded-byte limit and original operation deadline.
	pub async fn fetch_stream(
		&self,
		request: GuardedRequest,
	) -> Result<GuardedStreamResponse, NetworkError> {
		let deadline = tokio::time::Instant::now() + self.options.timeout;
		let (response, final_url) = tokio::time::timeout_at(deadline, self.open(request))
			.await
			.map_err(|_| NetworkError::Timeout)??;
		let mut response = GuardedStreamResponse {
			status: response.status(),
			headers: response.headers().clone(),
			final_url,
			response: Some(response),
			deadline,
			maximum: self.options.max_response_bytes,
			used: 0,
		};
		response.limit(self.options.max_response_bytes)?;
		Ok(response)
	}
	/// Performs a guarded GET/HEAD probe and cancels the final body after receiving headers.
	///
	/// Socket-time DNS checks, redirect bounds, cross-origin credential stripping and
	/// the operation deadline match `fetch`. The returned body is intentionally empty;
	/// a large or streaming representation does not make a successful target unreachable.
	pub async fn fetch_headers(
		&self,
		request: GuardedRequest,
	) -> Result<GuardedResponse, NetworkError> {
		if request.method != Method::GET && request.method != Method::HEAD {
			return Err(NetworkError::InvalidUrl);
		}
		let (response, final_url) = tokio::time::timeout(self.options.timeout, self.open(request))
			.await
			.map_err(|_| NetworkError::Timeout)??;
		Ok(GuardedResponse {
			status: response.status(),
			headers: response.headers().clone(),
			final_url,
			body: vec![],
		})
	}
	/// Validates and sends each hop while removing credentials across origins.
	async fn open(
		&self,
		mut request: GuardedRequest,
	) -> Result<(reqwest::Response, Url), NetworkError> {
		let mut current = assert_public_url(&request.url, self.options.allow_private)?;
		for hop in 0.. {
			if self.allowed_origin.as_ref().is_some_and(|allowed| allowed.origin() != current.origin()) {
				return Err(NetworkError::Blocked);
			}
			let mut outgoing = self
				.client
				.request(request.method.clone(), current.clone())
				.headers(request.headers.clone());
			if let Some(body) = &request.body {
				outgoing = outgoing.body(body.clone());
			}
			let response = outgoing.send().await.map_err(classify_transport)?;
			let status = response.status();
			let location = response
				.headers()
				.get(LOCATION)
				.and_then(|value| value.to_str().ok());
			if let (true, Some(location)) = (
				matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308)
					&& !self.options.manual_redirects,
				location,
			) {
				if hop >= self.options.max_redirects {
					return Err(NetworkError::RedirectLimit);
				}
				let next = current
					.join(location)
					.map_err(|_| NetworkError::InvalidUrl)?;
				assert_public_url(next.as_str(), self.options.allow_private)?;
				if current.origin() != next.origin() {
					for header in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION] {
						request.headers.remove(header);
					}
				}
				let switches = status == StatusCode::SEE_OTHER
					&& request.method != Method::GET
					&& request.method != Method::HEAD
					|| matches!(status.as_u16(), 301 | 302) && request.method == Method::POST;
				if switches {
					request.method = Method::GET;
					request.body = None;
					request.headers.remove(CONTENT_TYPE);
					request.headers.remove(CONTENT_LENGTH);
				}
				current = next;
				continue;
			}
			return Ok((response, current));
		}
		unreachable!("redirect loop exits through a bounded response or error")
	}
}

/// Checks URL literals and local hostnames before a connector can bypass DNS resolution.
pub fn assert_public_url(raw: &str, allow_private: bool) -> Result<Url, NetworkError> {
	let url = Url::parse(raw).map_err(|_| NetworkError::InvalidUrl)?;
	if !matches!(url.scheme(), "http" | "https")
		|| !url.username().is_empty()
		|| url.password().is_some()
	{
		return Err(NetworkError::InvalidUrl);
	}
	let host = url.host_str().ok_or(NetworkError::InvalidUrl)?;
	let host = normalized_hostname(host);
	if !allow_private
		&& (is_private_hostname(&host) || host.parse::<IpAddr>().is_ok_and(is_private_ip))
	{
		return Err(NetworkError::Blocked);
	}
	Ok(url)
}

/// Removes URL IPv6 brackets and a root-label dot before classifying a hostname.
pub fn normalized_hostname(host: &str) -> String {
	host.trim_start_matches('[')
		.trim_end_matches(']')
		.trim_end_matches('.')
		.to_lowercase()
}
/// Recognizes localhost and its reserved subdomains without issuing DNS queries.
pub fn is_private_hostname(host: &str) -> bool {
	host == "localhost" || host.ends_with(".localhost")
}
/// Applies the TypeScript public-network policy, including IPv4-in-IPv6 transports.
pub fn is_private_ip(address: IpAddr) -> bool {
	match address {
		IpAddr::V4(value) => private_v4(value),
		IpAddr::V6(value) => private_v6(value),
	}
}
/// Classifies IPv4 loopback, private, documentation, multicast and reserved ranges.
fn private_v4(value: Ipv4Addr) -> bool {
	let [a, b, c, _] = value.octets();
	a == 0
		|| a == 10
		|| a == 127
		|| (a == 100 && (64..=127).contains(&b))
		|| (a == 169 && b == 254)
		|| (a == 172 && (16..=31).contains(&b))
		|| (a == 192 && b == 0 && (c == 0 || c == 2))
		|| (a == 192 && b == 88 && c == 99)
		|| (a == 192 && b == 168)
		|| (a == 198 && (b == 18 || b == 19))
		|| (a == 198 && b == 51 && c == 100)
		|| (a == 203 && b == 0 && c == 113)
		|| a >= 224
}
/// Classifies native and embedded-address IPv6 ranges without DNS or string heuristics.
fn private_v6(value: Ipv6Addr) -> bool {
	let s = value.segments();
	let embedded = |a: u16, b: u16| {
		private_v4(Ipv4Addr::new(
			(a >> 8) as u8,
			a as u8,
			(b >> 8) as u8,
			b as u8,
		))
	};
	if s[..5] == [0; 5] && s[5] == 0xffff {
		return embedded(s[6], s[7]);
	}
	if s[..6] == [0; 6] {
		return true;
	}
	if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
		return embedded(s[6], s[7]);
	}
	if s[..3] == [0x64, 0xff9b, 1] {
		return true;
	}
	if s[0] == 0x2002 {
		return embedded(s[1], s[2]);
	}
	(s[0] == 0x2001 && (s[1] == 0 || s[1] == 0xdb8))
		|| (s[..4] == [0x100, 0, 0, 0])
		|| s[0] & 0xfe00 == 0xfc00
		|| s[0] & 0xffc0 == 0xfe80
		|| s[0] & 0xffc0 == 0xfec0
		|| s[0] & 0xff00 == 0xff00
}

/// Resolver policy applied by reqwest exactly when the connector obtains socket addresses.
struct PublicResolver {
	allow_private: bool,
}

mod browser;
pub use browser::{BrowserOrigin, BrowserProxyCredentials, BrowserProxySettings, connect_browser_destination};

/// Resolves a destination once and refuses any private answer under a public-only policy.
async fn checked_addresses(host: &str, port: u16, allow_private: bool) -> Result<Vec<SocketAddr>, NetworkError> {
	let addresses: Vec<_> = tokio::net::lookup_host((host, port)).await.map_err(|_| NetworkError::Transport)?.collect();
	if addresses.is_empty() || !allow_private && addresses.iter().any(|address| is_private_ip(address.ip())) {
		return Err(NetworkError::Blocked);
	}
	Ok(addresses)
}

impl Resolve for PublicResolver {
	/// Resolves once, validates every returned address, and returns only those checked addresses.
	fn resolve(&self, name: Name) -> Resolving {
		let allow_private = self.allow_private;
		let host = name.as_str().to_owned();
		Box::pin(async move {
			let addresses = checked_addresses(&host, 0, allow_private).await?;
			Ok(Box::new(addresses.into_iter()) as Addrs)
		})
	}
}

/// Preserves safe policy errors through reqwest's connection-error cause chain.
fn classify_transport(error: reqwest::Error) -> NetworkError {
	if error.is_timeout() {
		return NetworkError::Timeout;
	}
	let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
	while let Some(current) = cause {
		if let Some(blocked) = current.downcast_ref::<NetworkError>() {
			return blocked.clone();
		}
		cause = current.source();
	}
	NetworkError::Transport
}
/// Reads decoded response chunks without retaining bytes beyond the positive configured limit.
pub async fn read_response_bytes(
	mut response: reqwest::Response,
	max_bytes: usize,
) -> Result<Vec<u8>, NetworkError> {
	if max_bytes == 0
		|| response
			.content_length()
			.is_some_and(|length| length > max_bytes as u64)
	{
		return Err(NetworkError::BodyLimit);
	}
	let mut body = Vec::new();
	while let Some(chunk) = response.chunk().await.map_err(classify_transport)? {
		if chunk.len() > max_bytes.saturating_sub(body.len()) {
			return Err(NetworkError::BodyLimit);
		}
		body.extend_from_slice(&chunk);
	}
	Ok(body)
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
