//! Bounded Stripe API requests shared by the billing adapter.

use std::time::Duration;

use reqwest::{header::HeaderValue, Client, Method, Url};
use serde_json::Value;

use super::{invalid, BillingError, WebhookError};

const STRIPE_VERSION: &str = "2026-08-26.dahlia";
const MAX_RESPONSE: usize = 1 << 20;

/// A sanitized provider failure, with confirmed card outcomes distinguished from interrupted requests.
pub(super) enum StripeFailure {
	Unavailable,
	AuthenticationRequired,
	Declined,
}

impl From<StripeFailure> for WebhookError {
	/// All failed object lookups can be redelivered without leaking provider content.
	fn from(_: StripeFailure) -> Self {
		Self::ProviderUnavailable
	}
}

impl From<StripeFailure> for BillingError {
	/// Reports an incomplete provider request without including customer or payment data.
	fn from(_: StripeFailure) -> Self {
		invalid("Stripe API request failed")
	}
}

/// Makes versioned Stripe requests without exposing credentials or response bodies in errors.
pub struct StripeApi {
	origin: Url,
	authorization: HeaderValue,
	client: Client,
}

impl StripeApi {
	/// Uses the Stripe API by default, or an explicit trusted HTTPS or HTTP loopback origin.
	pub fn new(key: &str, origin: Option<&str>) -> Result<Self, BillingError> {
		if key.is_empty() || key.trim() != key {
			return Err(invalid("provide a nonempty Stripe API key"));
		}
		let mut authorization = HeaderValue::from_str(&format!("Bearer {key}"))
			.map_err(|_| invalid("provide a valid Stripe API key"))?;
		authorization.set_sensitive(true);
		let origin = Url::parse(origin.unwrap_or("https://api.stripe.com"))
			.ok()
			.filter(valid_origin)
			.ok_or_else(|| invalid("provide an HTTPS Stripe API origin or HTTP loopback origin"))?;
		let client = Client::builder()
			.timeout(Duration::from_secs(5))
			.redirect(reqwest::redirect::Policy::none())
			.build()
			.map_err(|_| invalid("Stripe HTTP client could not start"))?;
		Ok(Self {
			origin,
			authorization,
			client,
		})
	}

	/// Sends a bounded read request using Stripe's nested form query syntax.
	pub(super) async fn get(
		&self,
		path: &[&str],
		query: &[(&str, &str)],
	) -> Result<Value, StripeFailure> {
		let request = self.request(Method::GET, path)?.query(query);
		Self::read(request).await
	}

	/// Sends a form write with a caller-owned, stable idempotency key.
	pub(super) async fn post(
		&self,
		path: &[&str],
		form: &[(&str, &str)],
		key: Option<&str>,
	) -> Result<Value, StripeFailure> {
		let mut request = self.request(Method::POST, path)?.form(form);
		if let Some(key) = key {
			request = request.header("Idempotency-Key", key);
		}
		Self::read(request).await
	}

	/// Builds an authenticated request with resource segments confined to the configured origin.
	fn request(
		&self,
		method: Method,
		path: &[&str],
	) -> Result<reqwest::RequestBuilder, StripeFailure> {
		let mut url = self.origin.clone();
		url.path_segments_mut()
			.map_err(|_| StripeFailure::Unavailable)?
			.pop_if_empty()
			.push("v1")
			.extend(path.iter().copied());
		Ok(self
			.client
			.request(method, url)
			.header(reqwest::header::AUTHORIZATION, self.authorization.clone())
			.header("Stripe-Version", STRIPE_VERSION))
	}

	/// Decodes a bounded response and retains only known card error types from failed requests.
	async fn read(request: reqwest::RequestBuilder) -> Result<Value, StripeFailure> {
		let mut response = request
			.send()
			.await
			.map_err(|_| StripeFailure::Unavailable)?;
		let status = response.status();
		if !status.is_success() && !status.is_client_error() {
			return Err(StripeFailure::Unavailable);
		}
		let mut bytes = Vec::new();
		while let Some(chunk) = response
			.chunk()
			.await
			.map_err(|_| StripeFailure::Unavailable)?
		{
			if chunk.len() > MAX_RESPONSE - bytes.len() {
				return Err(StripeFailure::Unavailable);
			}
			bytes.extend_from_slice(&chunk);
		}
		let value: Value =
			serde_json::from_slice(&bytes).map_err(|_| StripeFailure::Unavailable)?;
		if status.is_success() {
			return Ok(value);
		}
		let error = &value["error"];
		if error["code"].as_str() == Some("invoice_payment_intent_requires_action") {
			return Err(StripeFailure::AuthenticationRequired);
		}
		if error["type"].as_str() == Some("card_error") {
			return Err(StripeFailure::Declined);
		}
		Err(StripeFailure::Unavailable)
	}
}

/// Requires an origin with no embedded credential, path, query or fragment.
fn valid_origin(origin: &Url) -> bool {
	let loopback = match origin.host() {
		Some(url::Host::Ipv4(address)) => address.is_loopback(),
		Some(url::Host::Ipv6(address)) => address.is_loopback(),
		Some(url::Host::Domain("localhost")) => true,
		_ => false,
	};
	origin.host().is_some()
		&& origin.username().is_empty()
		&& origin.password().is_none()
		&& origin.path() == "/"
		&& origin.query().is_none()
		&& origin.fragment().is_none()
		&& (origin.scheme() == "https" || origin.scheme() == "http" && loopback)
}

/// Restricts references that will become Stripe REST path segments.
pub(super) fn resource_id(value: &str) -> Result<&str, WebhookError> {
	if value.is_empty()
		|| value.len() > 255
		|| !value
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b':'))
	{
		return Err(WebhookError::Payload);
	}
	Ok(value)
}
