//! Builds and recovers Stripe invoices using the db3 invoice's frozen inputs.

use std::{collections::HashMap, future::Future, pin::Pin};

use chrono::SecondsFormat;
use serde::Deserialize;
use serde_json::Value;

use super::{
	invalid,
	stripe_api::{resource_id, StripeFailure},
	stripe_event_lookups::reference,
	BillingError, HostedBillingProvider, InvoiceCharge, InvoiceLine, InvoicePayment,
	InvoiceProvider, InvoiceStatus, StripeApi,
};

/// Stripe's invoice fields needed to confirm the customer and read collection outcomes.
#[derive(Deserialize)]
struct StripeInvoice {
	id: String,
	status: String,
	customer: Value,
	currency: String,
	hosted_invoice_url: Option<String>,
}

impl InvoiceProvider for StripeApi {
	/// Uses this adapter's existing Stripe client for customer and hosted pages.
	fn hosted_billing(&self) -> Option<&dyn HostedBillingProvider> {
		Some(self)
	}

	/// Assembles one invoice and collects it against the same Stripe reference on every retry.
	fn charge_invoice(
		&self,
		charge: InvoiceCharge,
	) -> Pin<Box<dyn Future<Output = Result<InvoicePayment, BillingError>> + Send + '_>> {
		Box::pin(async move {
			if resource_id(&charge.customer_id).is_err()
				|| charge.idempotency_key.is_empty()
				|| charge.lines.is_empty()
				|| charge.lines.len() > 250
			{
				return Err(invalid("invalid Stripe invoice inputs"));
			}
			let mut invoice = self.open_invoice(&charge).await?;
			if invoice.status == "draft" {
				invoice = self.finalize_invoice(&charge, &invoice.id).await?;
			}
			self.pay_invoice(invoice, &charge.idempotency_key).await
		})
	}
}

impl StripeApi {
	/// Uses a saved Stripe reference or binds a new draft before attaching invoice items.
	async fn open_invoice(&self, charge: &InvoiceCharge) -> Result<StripeInvoice, BillingError> {
		if let Some(provider_id) = &charge.provider_id {
			let id = resource_id(provider_id)
				.map_err(|_| invalid("invalid bound Stripe invoice reference"))?;
			let invoice = decode_invoice(self.get(&["invoices", id], &[]).await?)?;
			if invoice.id != id
				|| reference(&invoice.customer) != Some(&charge.customer_id)
				|| invoice.currency != charge.currency
			{
				return Err(invalid(
					"Stripe invoice does not match the saved customer or currency",
				));
			}
			return Ok(invoice);
		}
		let created = charge
			.risk
			.account_created_at
			.to_rfc3339_opts(SecondsFormat::Millis, true);
		let key = format!("{}:create", charge.idempotency_key);
		let invoice = decode_invoice(
			self.post(
				&["invoices"],
				&[
					("customer", &charge.customer_id),
					("currency", &charge.currency),
					("description", &charge.description),
					("collection_method", "charge_automatically"),
					("auto_advance", "false"),
					("pending_invoice_items_behavior", "exclude"),
					("metadata[db3_account_id]", &charge.risk.account_id),
					("metadata[db3_account_created_at]", &created),
				],
				Some(&key),
			)
			.await?,
		)?;
		if invoice.status != "draft"
			|| reference(&invoice.customer) != Some(&charge.customer_id)
			|| invoice.currency != charge.currency
		{
			return Err(StripeFailure::Unavailable.into());
		}
		if let Some(binding) = &charge.draft_binding {
			binding.bind(&invoice.id).await?;
		}
		Ok(invoice)
	}

	/// Reconciles previously attached items on a resumed draft before adding missing lines and finalizing.
	async fn finalize_invoice(
		&self,
		charge: &InvoiceCharge,
		id: &str,
	) -> Result<StripeInvoice, BillingError> {
		let attached = if charge.provider_id.is_some() {
			self.list_invoice_items(charge, id).await?
		} else {
			vec![false; charge.lines.len()]
		};
		for (index, line) in charge.lines.iter().enumerate() {
			if attached[index] {
				continue;
			}
			let sequence = index.to_string();
			let key = format!("{}:item:{index}", charge.idempotency_key);
			self.post(
				&["invoiceitems"],
				&[
					("customer", &charge.customer_id),
					("invoice", id),
					("currency", &charge.currency),
					("amount", &line.amount.to_string()),
					("description", &line_text(line)),
					("metadata[db3_line_index]", &sequence),
				],
				Some(&key),
			)
			.await?;
		}
		let key = format!("{}:finalize", charge.idempotency_key);
		let invoice = decode_invoice(
			self.post(&["invoices", id, "finalize"], &[], Some(&key))
				.await?,
		)?;
		if invoice.id != id {
			return Err(StripeFailure::Unavailable.into());
		}
		Ok(invoice)
	}

	/// Reads and validates the saved draft's items so retries can skip completed writes after key expiry.
	async fn list_invoice_items(
		&self,
		charge: &InvoiceCharge,
		id: &str,
	) -> Result<Vec<bool>, BillingError> {
		#[derive(Deserialize)]
		struct Page {
			data: Vec<Item>,
			has_more: bool,
		}
		#[derive(Deserialize)]
		struct Item {
			id: String,
			currency: String,
			description: String,
			amount: u64,
			metadata: HashMap<String, String>,
		}
		let mut attached = vec![false; charge.lines.len()];
		let mut cursor = String::new();
		loop {
			let mut query = vec![("invoice", id), ("limit", "100")];
			if !cursor.is_empty() {
				query.push(("starting_after", &cursor));
			}
			let page: Page = serde_json::from_value(self.get(&["invoiceitems"], &query).await?)
				.map_err(|_| StripeFailure::Unavailable)?;
			for item in &page.data {
				let number = item
					.metadata
					.get("db3_line_index")
					.and_then(|value| value.parse::<usize>().ok())
					.filter(|index| *index < charge.lines.len() && !attached[*index])
					.ok_or_else(|| invalid("Stripe draft items do not match the saved invoice"))?;
				let line = &charge.lines[number];
				if item.currency != charge.currency
					|| item.amount != line.amount
					|| item.description != line_text(line)
				{
					return Err(invalid("Stripe draft items do not match the saved invoice"));
				}
				attached[number] = true;
			}
			if !page.has_more {
				return Ok(attached);
			}
			let next = page
				.data
				.last()
				.map(|item| item.id.as_str())
				.filter(|next| *next != cursor)
				.and_then(|next| resource_id(next).ok())
				.ok_or(StripeFailure::Unavailable)?;
			cursor = next.into();
		}
	}

	/// Attempts off-session payment while preserving the hosted path for outstanding invoices.
	async fn pay_invoice(
		&self,
		invoice: StripeInvoice,
		key: &str,
	) -> Result<InvoicePayment, BillingError> {
		let mut result = InvoicePayment {
			provider_id: invoice.id,
			status: InvoiceStatus::Pending,
			pay_url: invoice.hosted_invoice_url,
		};
		match invoice.status.as_str() {
			"paid" => result.status = InvoiceStatus::Paid,
			"void" | "uncollectible" => result.status = InvoiceStatus::Failed,
			"open" => {
				let key = format!("{key}:pay");
				match self
					.post(
						&["invoices", &result.provider_id, "pay"],
						&[("off_session", "true")],
						Some(&key),
					)
					.await
				{
					Ok(value) => {
						let paid = decode_invoice(value)?;
						if paid.id != result.provider_id
							|| !matches!(paid.status.as_str(), "paid" | "open")
						{
							return Err(StripeFailure::Unavailable.into());
						}
						if paid.status == "paid" {
							result.status = InvoiceStatus::Paid;
						} else if paid.hosted_invoice_url.is_some() {
							result.pay_url = paid.hosted_invoice_url;
						}
					}
					Err(StripeFailure::AuthenticationRequired) => {}
					Err(StripeFailure::Declined) => result.status = InvoiceStatus::Failed,
					Err(error) => return Err(error.into()),
				}
			}
			_ => return Err(StripeFailure::Unavailable.into()),
		}
		Ok(result)
	}
}

/// Decodes the Stripe response and ensures its ID can safely be used as a path segment.
fn decode_invoice(value: Value) -> Result<StripeInvoice, BillingError> {
	let invoice: StripeInvoice =
		serde_json::from_value(value).map_err(|_| StripeFailure::Unavailable)?;
	resource_id(&invoice.id).map_err(|_| StripeFailure::Unavailable)?;
	Ok(invoice)
}

/// Formats a usage line with the common quantity and unit labels.
fn line_text(line: &InvoiceLine) -> String {
	if line.unit == "pack" && line.quantity == 1 {
		return line.label.clone();
	}
	let plural = if line.quantity == 1 { "" } else { "s" };
	format!("{} · {} {}{}", line.label, line.quantity, line.unit, plural)
}
