//! Hosted form input and durable admission.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Number, Value};

use super::super::run::{normalize, number};
use super::super::values::{javascript_text, secret_name, ReferenceScope};
use super::super::{GraphDefinition, GraphRunError, GraphTrigger};
use super::form_html::{render_form, render_form_done};
use super::turnstile::{verify_turnstile, MAX_TURNSTILE_TOKEN_BYTES};
use super::{run_error, DurableGraph, GraphTriggerError, RunLineage, TurnstileVerification};
use crate::flows::{ValueDefinitions, ValueKind, Values};

type Verify =
	dyn Fn(TurnstileVerification) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync;

/// An app-scoped host for the browser form triggers in its catalogue.
#[derive(Clone)]
pub struct GraphFormHost {
	flows: Arc<DurableGraph>,
	verify: Arc<Verify>,
}

/// Decoded fields and peer address supplied by the HTTP adapter.
pub struct GraphFormSubmission<'a> {
	pub action: &'a str,
	pub fields: &'a BTreeMap<String, String>,
	pub remote_ip: Option<IpAddr>,
}

/// HTML and its embedding policy, ready for an HTTP adapter.
pub struct GraphFormResponse {
	pub status: u16,
	pub headers: BTreeMap<String, String>,
	pub html: String,
}

/// The public presentation of an app-owned form definition.
pub(super) struct FormSettings {
	pub(super) title: Option<String>,
	pub(super) intro: Option<String>,
	pub(super) submit: Option<String>,
	pub(super) thanks: Option<String>,
	pub(super) site_key: Option<String>,
	pub(super) fields: Vec<String>,
	headers: BTreeMap<String, String>,
}

impl GraphFormHost {
	/// Uses server-side Siteverify for triggers configured with Turnstile.
	pub fn new(flows: Arc<DurableGraph>) -> Self {
		Self::with_verifier(flows, verify_turnstile)
	}

	/// Supplies the application's external challenge verifier.
	pub fn with_verifier<F, Fut>(flows: Arc<DurableGraph>, verify: F) -> Self
	where
		F: Fn(TurnstileVerification) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = bool> + Send + 'static,
	{
		Self {
			flows,
			verify: Arc::new(move |request| Box::pin(verify(request))),
		}
	}

	/// Renders the declared inputs without starting work.
	pub async fn form_page(
		&self,
		flow: &str,
		trigger: &str,
		action: &str,
	) -> Result<GraphFormResponse, GraphTriggerError> {
		let (definition, trigger) = self
			.flows
			.find_trigger(flow, trigger, "trigger.form")
			.await?;
		let settings = self.settings(&definition, &trigger)?;
		let html = render_form(&definition, &settings, action, &BTreeMap::new(), "");
		Ok(settings.respond(200, html))
	}

	/// Starts a run only after the declared challenge and input validation pass.
	pub async fn submit_form(
		&self,
		flow: &str,
		trigger: &str,
		submission: GraphFormSubmission<'_>,
	) -> Result<GraphFormResponse, GraphTriggerError> {
		let (definition, trigger) = self
			.flows
			.find_trigger(flow, trigger, "trigger.form")
			.await?;
		let settings = self.settings(&definition, &trigger)?;
		let again = |message: &str| {
			render_form(
				&definition,
				&settings,
				submission.action,
				submission.fields,
				message,
			)
		};
		if submission
			.fields
			.get("_website")
			.is_some_and(|value| !value.is_empty())
		{
			return Ok(settings.respond(200, render_form_done(&settings)));
		}
		if settings.site_key.is_some() {
			let secret = trigger
				.config
				.get("turnstileSecret")
				.and_then(|value| secret_name(value, false))
				.and_then(|name| self.flows.environment.get(name))
				.filter(|value| !value.is_empty())
				.ok_or_else(form_not_configured)?;
			let response = submission
				.fields
				.get("cf-turnstile-response")
				.map_or("", String::as_str);
			if response.is_empty()
				|| response.len() > MAX_TURNSTILE_TOKEN_BYTES
				|| !(self.verify)(TurnstileVerification {
					secret: secret.clone(),
					response: response.into(),
					remote_ip: submission.remote_ip,
				})
				.await
			{
				return Ok(
					settings.respond(422, again("Please complete the check and send again."))
				);
			}
		}
		let values = form_values(&definition.inputs, submission.fields);
		let values = match normalize(values, &definition.inputs, "input") {
			Ok(values) => values,
			Err(error) => {
				let message = input_error(error, &definition.inputs, submission.fields);
				return Ok(settings.respond(422, again(&message)));
			}
		};
		let graph = self.flows.compile_executable(definition)?;
		let prepared = DurableGraph::snapshot_graph(graph, values)?;
		self.flows
			.admit(prepared, RunLineage::default(), None)
			.await?;
		Ok(settings.respond(200, render_form_done(&settings)))
	}

	/// Resolves display references against the app's settings, without request inputs.
	fn settings(
		&self,
		definition: &GraphDefinition,
		trigger: &GraphTrigger,
	) -> Result<FormSettings, GraphTriggerError> {
		let scope = ReferenceScope {
			input: &Values::new(),
			steps: &BTreeMap::new(),
			environment: &self.flows.environment,
		};
		let text = |key: &str| -> Result<Option<String>, GraphTriggerError> {
			match scope
				.resolve(trigger.config.get(key).unwrap_or(&Value::Null), false)
				.map_err(run_error)?
			{
				Value::String(content) if !content.is_empty() => Ok(Some(content)),
				_ => Ok(None),
			}
		};
		let site_key = text("turnstileSiteKey")?;
		if site_key.is_none() && trigger.config.contains_key("turnstileSiteKey") {
			return Err(form_not_configured());
		}
		let fields = match trigger.config.get("fields").and_then(Value::as_array) {
			Some(fields) => fields
				.iter()
				.map(javascript_text)
				.filter(|name| definition.inputs.contains_key(name))
				.collect(),
			None => definition.inputs.keys().cloned().collect(),
		};
		Ok(FormSettings {
			title: text("title")?,
			intro: text("intro")?,
			submit: text("submit")?,
			thanks: text("thanks")?,
			site_key,
			fields,
			headers: form_headers(trigger.config.get("embedOn")),
		})
	}
}

impl FormSettings {
	/// Attaches the declared cache and framing policy to the rendered document.
	fn respond(&self, status: u16, html: String) -> GraphFormResponse {
		GraphFormResponse {
			status,
			html,
			headers: self.headers.clone(),
		}
	}
}

/// Reports a missing setting on a guarded form.
fn form_not_configured() -> GraphTriggerError {
	GraphTriggerError::reject(503, "This form is not set up yet.")
}

/// Converts sanitized named fields to their declared wire value kinds.
fn form_values(fields: &ValueDefinitions, submitted: &BTreeMap<String, String>) -> Values {
	fields
		.iter()
		.filter_map(|(name, field)| {
			let raw = submitted.get(name).map_or("", String::as_str);
			let value = match field.r#type {
				ValueKind::Boolean => Value::Bool(raw == "on" || raw == "true"),
				_ if raw.is_empty() => return None,
				ValueKind::Number => {
					let text = Value::String(raw.into());
					Number::from_f64(number(&text)).map_or(text, Value::Number)
				}
				_ => Value::String(raw.into()),
			};
			Some((name.clone(), value))
		})
		.collect()
}

/// Describes a validation issue with the public field name and expected value.
fn input_error(
	error: GraphRunError,
	fields: &ValueDefinitions,
	submitted: &BTreeMap<String, String>,
) -> String {
	let GraphRunError::Invalid(path) = error else {
		return "Check the form and send again.".into();
	};
	let Some(name) = path.strip_prefix("input.") else {
		return "Check the form and send again.".into();
	};
	let Some(field) = fields.get(name) else {
		return "Check the form and send again.".into();
	};
	let label = super::form_html::upper_first(name);
	if field.required
		&& field.default.as_ref().is_none_or(Value::is_null)
		&& submitted.get(name).is_none_or(String::is_empty)
	{
		return format!("{label} is required.");
	}
	let article = if matches!(field.r#type, ValueKind::Array | ValueKind::Object) {
		"an"
	} else {
		"a"
	};
	format!(
		"{label} must be {article} {}.",
		format!("{:?}", field.r#type).to_ascii_lowercase()
	)
}

/// Builds the public form's framing policy from individual CSP source tokens.
fn form_headers(embed: Option<&Value>) -> BTreeMap<String, String> {
	let ancestors = match embed.and_then(Value::as_array) {
		Some(sources) if !sources.is_empty() => {
			let accepted: Option<Vec<_>> = sources
				.iter()
				.map(|source| {
					source.as_str().filter(|token| {
						!token.is_empty()
							&& token.bytes().all(|byte| {
								(0x21..0x7f).contains(&byte) && byte != b';' && byte != b','
							})
					})
				})
				.collect();
			accepted.map_or_else(|| "'none'".into(), |sources| sources.join(" "))
		}
		_ => "*".into(),
	};
	BTreeMap::from([
		("content-type".into(), "text/html; charset=utf-8".into()),
		("cache-control".into(), "no-store".into()),
		("content-security-policy".into(), format!(
			"default-src 'none'; style-src 'unsafe-inline'; script-src https://challenges.cloudflare.com; frame-src https://challenges.cloudflare.com; connect-src https://challenges.cloudflare.com; form-action 'self'; frame-ancestors {ancestors}"
		)),
		("referrer-policy".into(), "strict-origin-when-cross-origin".into()),
	])
}
