//! Mounts the optionally configured Notes Stripe billing endpoint.

use std::{
	path::{Path, PathBuf},
	sync::Arc,
};

use chrono::Utc;
use db3_app::{
	billing::{
		BillingError, Invoicing, PlanStarted, Pricing, StripeApi, StripeInvoiceWebhook, Usage,
		WebhookError,
	},
	db::Database,
	http::{Method, Request, Response, Router},
};

use crate::DemoResult;

/// Notes invoice callback path, mounted only when its verifier is configured.
pub(super) const PATH: &str = "/api/notes/billing/webhook";

/// Installs the exact signed callback path when a Notes endpoint secret is configured.
pub(super) fn mount(routes: &mut Router, database: &Database) -> DemoResult {
	let Ok(secret) = std::env::var("DB3_NOTES_STRIPE_WEBHOOK_SECRET") else {
		return Ok(());
	};
	if secret.is_empty() {
		return Ok(());
	}
	let mut verifier = StripeInvoiceWebhook::new(vec![secret])?;
	if let Ok(key) = std::env::var("DB3_NOTES_STRIPE_API_KEY") {
		if !key.is_empty() {
			let origin = std::env::var("DB3_NOTES_STRIPE_API_ORIGIN")
				.ok()
				.filter(|origin| !origin.is_empty());
			verifier = verifier.with_api(StripeApi::new(&key, origin.as_deref())?);
		}
	}
	let verifier = Arc::new(verifier);
	let pricing = Pricing::parse(&std::fs::read("db3/billing.json")?)?;
	let usage = Arc::new(Usage::new(database.clone(), pricing));
	let plan_started_file = plan_started_file().map(Arc::new);
	routes.route_with_body_limit(
		Method::Post,
		PATH,
		1 << 20,
		move |request, _| {
			let verifier = Arc::clone(&verifier);
			let usage = Arc::clone(&usage);
			let plan_started_file = plan_started_file.clone();
			async move {
				let invoices = Invoicing::new(&usage, None);
				let invoices = with_plan_started_file(
					invoices,
					plan_started_file.as_deref().map(PathBuf::as_path),
				);
				Ok(receive(request, &invoices, &verifier).await)
			}
		},
	)?;
	Ok(())
}

/// Reads the optional activation destination shared by the web role and console.
pub fn plan_started_file() -> Option<PathBuf> {
	std::env::var_os("DB3_NOTES_PLAN_STARTED_FILE")
		.filter(|path| !path.is_empty())
		.map(PathBuf::from)
}

/// Shares the configured listener between webhook intake and console replay.
pub fn with_plan_started_file<'a>(
	invoices: Invoicing<'a>,
	path: Option<&'a Path>,
) -> Invoicing<'a> {
	match path {
		Some(path) => invoices.with_plan_started(move |event| write_plan_started(path, event)),
		None => invoices,
	}
}

/// Makes the latest activation visible as a complete JSON file.
async fn write_plan_started(path: &Path, event: PlanStarted) -> Result<(), BillingError> {
	use tokio::io::AsyncWriteExt;
	let body =
		serde_json::to_vec(&event).map_err(|error| BillingError::Invalid(error.to_string()))?;
	let mut options = tokio::fs::OpenOptions::new();
	options.write(true).create_new(true);
	#[cfg(unix)]
	options.mode(0o600);
	let temporary = path.with_file_name(format!(".plan-started-{}", ulid::Ulid::new()));
	let result = async {
		let mut file = options.open(&temporary).await?;
		file.write_all(&body).await?;
		file.flush().await?;
		drop(file);
		tokio::fs::rename(&temporary, path).await
	}
	.await;
	if result.is_err() {
		let _ = tokio::fs::remove_file(&temporary).await;
	}
	result.map_err(|error| BillingError::Invalid(error.to_string()))
}

/// Applies the verified body with a safe response for redelivery or invalid input.
async fn receive(
	request: Request,
	invoices: &Invoicing<'_>,
	verifier: &StripeInvoiceWebhook,
) -> Response {
	let signature = request
		.headers
		.get("stripe-signature")
		.map_or("", String::as_str);
	match invoices
		.handle_webhook(verifier, &request.body, signature, Utc::now())
		.await
	{
		Ok(()) => Response::json(200, br#"{"received":true}"#.to_vec()),
		Err(WebhookError::Signature | WebhookError::Payload) => {
			Response::json(400, br#"{"message":"Invalid billing webhook."}"#.to_vec())
		}
		Err(WebhookError::AwaitingInvoice) => Response::json(
			503,
			br#"{"message":"Billing webhook is awaiting its invoice."}"#.to_vec(),
		),
		Err(WebhookError::ProviderUnavailable) => Response::json(
			503,
			br#"{"message":"Billing provider lookup is unavailable."}"#.to_vec(),
		),
		Err(WebhookError::Billing(_)) => Response::json(
			500,
			br#"{"message":"Billing webhook could not be applied."}"#.to_vec(),
		),
	}
}
