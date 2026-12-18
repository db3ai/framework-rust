//! Version 2 webhook admission independent of an HTTP transport.

use serde::Serialize;
use serde_json::{Number, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;
use subtle::ConstantTimeEq;

use super::super::run::normalize;
use super::{DurableGraph, GraphTriggerError, RunLineage, Tx};
use crate::flows::{FlowError, Values};

/// Parsed request values used by the webhook contract.
pub struct GraphWebhookRequest<'a> {
	pub authorization: Option<&'a str>,
	pub idempotency_key: Option<&'a str>,
	pub body: Value,
}

/// The accepted run ID and whether an existing delivery was returned.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphWebhookResult {
	pub run_id: String,
	pub duplicate: bool,
}

/// The shared trigger error as returned by webhook delivery.
pub type GraphWebhookError = GraphTriggerError;

/// Hashes of the scope-specific delivery key and its normalized input.
pub(super) struct WebhookDelivery {
	key: [u8; 32],
	payload: [u8; 32],
}

impl DurableGraph {
	/// Accepts an authenticated webhook through the same run and queue store.
	/// The application resolver accepts flow names and ULIDs. Token settings
	/// come from the values supplied by `with_environment`.
	pub async fn webhook(
		&self,
		flow: &str,
		trigger: &str,
		request: GraphWebhookRequest<'_>,
	) -> Result<GraphWebhookResult, GraphWebhookError> {
		let (definition, hook) = self.find_trigger(flow, trigger, "trigger.webhook").await?;
		let expected = hook
			.config
			.get("token")
			.and_then(|value| value.get("secret"))
			.and_then(Value::as_str)
			.and_then(|name| self.environment.get(name));
		if !matches_token(request.authorization, expected.map(String::as_str)) {
			return Err(GraphWebhookError::reject(
				401,
				"Webhook credentials are invalid or the webhook is unavailable.",
			));
		}
		if request
			.idempotency_key
			.is_some_and(|key| !valid_delivery_key(key))
		{
			return Err(GraphWebhookError::reject(
				400,
				"Idempotency-Key must be 1 to 128 visible ASCII characters.",
			));
		}
		let Value::Object(input) = request.body else {
			return Err(GraphWebhookError::reject(
				400,
				"Send a JSON object with the flow inputs.",
			));
		};
		let input = normalize(input.into_iter().collect(), &definition.inputs, "input")
			.map_err(|error| GraphWebhookError::reject(400, error.to_string()))?;
		let delivery = if let Some(key) = request.idempotency_key {
			Some(WebhookDelivery {
				key: Sha256::digest(format!("{}:{trigger}:{key}", definition.id).as_bytes()).into(),
				payload: payload_hash(&input)?,
			})
		} else {
			None
		};
		let graph = self.compile_executable(definition)?;
		let prepared = Self::snapshot_graph(graph, input)?;
		self.admit(prepared, RunLineage::default(), delivery).await
	}
}

impl WebhookDelivery {
	/// Locks and returns the winner for a key. The caller commits a new receipt
	/// with its run, so no other transaction can observe a half-admitted run.
	pub(super) async fn reserve(
		&self,
		tx: &mut Tx<'_>,
		proposed_id: &str,
	) -> Result<GraphWebhookResult, GraphWebhookError> {
		sqlx::query(
			"INSERT INTO db3_flow_graph_webhook_deliveries (delivery_key,payload_hash,run_id)
			VALUES(?,?,?) ON DUPLICATE KEY UPDATE delivery_key=delivery_key",
		)
		.bind(self.key.as_slice())
		.bind(self.payload.as_slice())
		.bind(proposed_id)
		.execute(&mut **tx)
		.await?;
		let row = sqlx::query(
			"SELECT payload_hash,CAST(run_id AS CHAR CHARACTER SET utf8mb4) AS run_id
			FROM db3_flow_graph_webhook_deliveries WHERE delivery_key=? FOR UPDATE",
		)
		.bind(self.key.as_slice())
		.fetch_one(&mut **tx)
		.await?;
		let payload_hash: Vec<u8> = row.try_get("payload_hash")?;
		if !bool::from(payload_hash.as_slice().ct_eq(&self.payload)) {
			return Err(GraphWebhookError::reject(
				409,
				"This Idempotency-Key was already used with different inputs.",
			));
		}
		let run_id: String = row.try_get("run_id")?;
		Ok(GraphWebhookResult {
			duplicate: run_id != proposed_id,
			run_id,
		})
	}
}

/// Checks bearer syntax and compares fixed-length digests.
fn matches_token(header: Option<&str>, expected: Option<&str>) -> bool {
	let (Some(header), Some(expected)) = (header, expected.filter(|value| !value.is_empty()))
	else {
		return false;
	};
	let mut parts = header.split_whitespace();
	let (Some(scheme), Some(given), None) = (parts.next(), parts.next(), parts.next()) else {
		return false;
	};
	header.trim() == header
		&& scheme.eq_ignore_ascii_case("Bearer")
		&& bool::from(Sha256::digest(given.as_bytes()).ct_eq(&Sha256::digest(expected.as_bytes())))
}

/// Checks the shared visible-ASCII and length bounds before key hashing.
fn valid_delivery_key(key: &str) -> bool {
	(1..=128).contains(&key.len()) && key.bytes().all(|value| (b'!'..=b'~').contains(&value))
}

/// Hashes an ordered JSON representation with the same numeric equality as
/// parsed TypeScript input. Native run snapshots retain their input values.
fn payload_hash(input: &Values) -> Result<[u8; 32], GraphWebhookError> {
	let mut value = serde_json::to_value(input)
		.map_err(|_| FlowError::Validation("stored webhook input".into()))?;
	canonical_values(&mut value, 0)?;
	let json = serde_json::to_vec(&value)
		.map_err(|_| FlowError::Validation("stored webhook input".into()))?;
	Ok(Sha256::digest(json).into())
}

/// Bounds nesting and canonicalizes object keys and numbers for existing delivery fingerprints.
fn canonical_values(value: &mut Value, depth: usize) -> Result<(), GraphWebhookError> {
	if depth > 32 {
		return Err(GraphWebhookError::reject(
			400,
			"JSON inputs may be nested at most 32 levels.",
		));
	}
	match value {
		Value::Object(fields) => {
			fields.sort_keys();
			for field in fields.values_mut() {
				canonical_values(field, depth + 1)?;
			}
		}
		Value::Array(items) => {
			for item in items {
				canonical_values(item, depth + 1)?;
			}
		}
		Value::Number(number) => {
			if let Some(value) = number.as_f64() {
				*number = if value == 0.0 {
					Number::from(0)
				} else {
					Number::from_f64(value)
						.ok_or(FlowError::Validation("stored webhook number".into()))?
				};
			}
		}
		_ => {}
	}
	Ok(())
}
