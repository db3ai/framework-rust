//! Mail transport selection from an app-supplied environment reader.

use super::{
	FileMailTransport, Mail, MailAddress, MailError, MailTransport, MailgunTransport,
	ResendTransport, DEFAULT_SENDER,
};
use crate::config::Env;
use std::path::PathBuf;
use std::sync::Arc;

impl Mail {
	/// Creates Mail from the supplied settings; MAIL_FROM overrides the app fallback.
	pub fn from_env(env: &Env, fallback_from: Option<MailAddress>) -> Result<Self, MailError> {
		let from = value(env, "MAIL_FROM")
			.map(MailAddress::Address)
			.or_else(|| {
				fallback_from
					.filter(|sender| !matches!(sender, MailAddress::Address(raw) if raw.is_empty()))
			})
			.unwrap_or_else(|| DEFAULT_SENDER.into());
		Ok(Self::new(from, transport_from_env(env)?))
	}
}

/// Selects a transport without sending or opening a preview directory.
/// Empty and unrecognised selections use the local file transport.
pub fn transport_from_env(env: &Env) -> Result<Arc<dyn MailTransport>, MailError> {
	let selected = value(env, "MAIL_TRANSPORT")
		.or_else(|| value(env, "MAIL_MAILER"))
		.unwrap_or_default()
		.to_ascii_lowercase();
	match selected.as_str() {
		"resend" => {
			let key = value(env, "RESEND_API_KEY").ok_or(MailError::Invalid)?;
			let endpoint = value(env, "RESEND_BASE_URL");
			Ok(Arc::new(ResendTransport::new(
				key,
				endpoint.as_deref().unwrap_or("https://api.resend.com"),
			)?))
		}
		"mailgun" => {
			let key = value(env, "MAILGUN_API_KEY").ok_or(MailError::Invalid)?;
			let domain = value(env, "MAILGUN_DOMAIN").ok_or(MailError::Invalid)?;
			let endpoint = value(env, "MAILGUN_BASE_URL");
			Ok(Arc::new(MailgunTransport::new(
				key,
				domain,
				endpoint.as_deref().unwrap_or("https://api.mailgun.net/v3"),
			)?))
		}
		_ => {
			let directory = match value(env, "MAIL_FILE_DIRECTORY") {
				Some(path) => PathBuf::from(path),
				None => std::env::current_dir()
					.map_err(|_| MailError::Io)?
					.join("storage/mail"),
			};
			Ok(Arc::new(FileMailTransport::new(directory)))
		}
	}
}

/// Treats empty settings as absent, preserving a nonempty operator value verbatim.
fn value(env: &Env, name: &str) -> Option<String> {
	env.string(name).filter(|value| !value.is_empty())
}
