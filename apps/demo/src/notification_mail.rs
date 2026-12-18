//! File outbox and loopback provider configuration for the Notes launcher.

use std::path::Path;

use db3_app::config::Env;
use db3_app::mail::Mail;
use db3_demo::{DemoApplication, DemoResult};

/// Selects exactly one optional mail transport for an app's notification configuration.
pub(super) async fn sender(
	outbox: Option<&Path>,
	provider: Option<&str>,
) -> DemoResult<Option<Mail>> {
	let provider = match (outbox, provider) {
		(Some(_), Some(_)) => return Err("select a Notes notification outbox or provider".into()),
		(Some(path), None) => return Ok(Some(DemoApplication::notification_outbox(path).await?)),
		(None, Some(provider)) => provider,
		(None, None) => return Ok(None),
	};
	let (sender, _) = open_loopback_mail(provider)?;
	Ok(Some(sender))
}

/// Constructs a production adapter and resolves the sender for either local Notes mail example.
pub(super) fn open_loopback_mail(provider: &str) -> DemoResult<(Mail, String)> {
	let endpoint_name = match provider {
		"resend" => "RESEND_BASE_URL",
		"mailgun" => "MAILGUN_BASE_URL",
		_ => return Err("select resend or mailgun for the Notes mail provider".into()),
	};
	let endpoint = loopback_endpoint(endpoint_name)?;
	let provider = provider.to_owned();
	let env = Env::from_source(move |name| match name {
		"MAIL_TRANSPORT" => Some(provider.clone()),
		name if name == endpoint_name => Some(endpoint.clone()),
		_ => std::env::var(name).ok(),
	});
	let mail = Mail::from_env(&env, None)?;
	let from = mail.default_sender().formatted();
	Ok((mail, from))
}

/// Checks that the demo's provider endpoint is an explicitly configured loopback address.
fn loopback_endpoint(name: &str) -> DemoResult<String> {
	let raw = std::env::var(name).unwrap_or_default();
	let url = url::Url::parse(&raw)
		.map_err(|_| format!("the Notes mail provider requires a loopback {name}"))?;
	if !matches!(url.scheme(), "http" | "https")
		|| !super::loopback(&url)
		|| !url.username().is_empty()
		|| url.password().is_some()
		|| url.query().is_some()
		|| url.fragment().is_some()
	{
		return Err(format!("the Notes mail provider requires a loopback {name}").into());
	}
	Ok(raw)
}
