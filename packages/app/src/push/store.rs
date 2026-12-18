//! Durable subscriptions and delivery reconciliation shared by web and worker processes.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use p256::elliptic_curve::sec1::ToEncodedPoint;
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use sqlx::{mysql::MySqlRow, Row};
use ulid::Ulid;

use crate::db::Database;

use super::{parse_keys, prefix, BrowserKeys, Device, Push, PushError, Subscription};

/// A private snapshot of the credentials being used by a delivery.
pub(super) struct Target {
	id: String,
	pub(super) endpoint: String,
	pub(super) keys: BrowserKeys,
}

const DEVICE_COLUMNS: &str = "id,label,
	CONCAT(LEFT(DATE_FORMAT(created_at,'%Y-%m-%dT%H:%i:%s.%f'),23),'Z') AS created_iso,
	CONCAT(LEFT(DATE_FORMAT(last_used_at,'%Y-%m-%dT%H:%i:%s.%f'),23),'Z') AS used_iso";

impl Push {
	/// Installs the browser subscription table using the stable physical fields.
	pub async fn install_schema(database: &Database) -> Result<(), PushError> {
		sqlx::query(
			"CREATE TABLE IF NOT EXISTS push_subscriptions (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
				user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
				endpoint TEXT NOT NULL,
				endpoint_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
				p256dh VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
				auth VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
				label VARCHAR(120) NULL,
				created_at DATETIME(3) NOT NULL,
				last_used_at DATETIME(3) NULL,
				INDEX push_recipient (user_id,created_at)
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		)
		.execute(database.executor())
		.await?;
		Ok(())
	}

	/// Saves a device, transferring a previously registered endpoint to the new owner atomically.
	pub async fn subscribe(
		&self,
		user: &str,
		input: Subscription,
		label: Option<&str>,
	) -> Result<Device, PushError> {
		if user.is_empty() || user.encode_utf16().count() > 255 {
			return Err(PushError::Invalid);
		}
		let endpoint = self.endpoint(&input.endpoint)?;
		let (receiver, secret) = parse_keys(&input.keys)?;
		let label = label
			.map(|value| prefix(value.trim(), 120))
			.filter(|value| !value.is_empty());
		let hash = endpoint_hash(endpoint.as_str());
		sqlx::query(
			"INSERT INTO push_subscriptions (id,user_id,endpoint,endpoint_hash,p256dh,auth,label,created_at)
			VALUES (?,?,?,?,?,?,?,UTC_TIMESTAMP(3))
			ON DUPLICATE KEY UPDATE user_id=VALUES(user_id),endpoint=VALUES(endpoint),
				p256dh=VALUES(p256dh),auth=VALUES(auth),label=VALUES(label)",
		).bind(Ulid::new().to_string()).bind(user).bind(endpoint.as_str()).bind(&hash)
			.bind(URL_SAFE_NO_PAD.encode(receiver.to_encoded_point(false).as_bytes()))
			.bind(URL_SAFE_NO_PAD.encode(&secret[..])).bind(label).execute(self.database.executor()).await?;
		let query = format!("SELECT {DEVICE_COLUMNS} FROM push_subscriptions WHERE endpoint_hash=? AND BINARY user_id=?");
		let row = sqlx::query(&query)
			.bind(hash)
			.bind(user)
			.fetch_one(self.database.executor())
			.await?;
		device(row)
	}

	/// Deletes a stored endpoint only when it belongs to the authenticated owner.
	pub async fn unsubscribe(&self, user: &str, endpoint: &str) -> Result<bool, PushError> {
		let result = sqlx::query(
			"DELETE FROM push_subscriptions WHERE endpoint_hash=? AND BINARY user_id=?",
		)
		.bind(endpoint_hash(endpoint))
		.bind(user)
		.execute(self.database.executor())
		.await?;
		Ok(result.rows_affected() > 0)
	}

	/// Reports whether the account has any saved devices.
	pub async fn has_devices(&self, user: &str) -> Result<bool, PushError> {
		let present = sqlx::query_scalar(
			"SELECT EXISTS(SELECT 1 FROM push_subscriptions WHERE user_id=? AND BINARY user_id=?)",
		)
		.bind(user)
		.bind(user)
		.fetch_one(self.database.executor())
		.await?;
		Ok(present)
	}

	/// Lists safe metadata for up to fifty owned devices, newest first.
	pub async fn devices(&self, user: &str) -> Result<Vec<Device>, PushError> {
		let query = format!(
			"SELECT {DEVICE_COLUMNS} FROM push_subscriptions WHERE user_id=? AND BINARY user_id=?
			ORDER BY created_at DESC,id DESC LIMIT 50"
		);
		let rows = sqlx::query(&query)
			.bind(user)
			.bind(user)
			.fetch_all(self.database.executor())
			.await?;
		rows.into_iter().map(device).collect()
	}

	/// Reads private credentials under the authenticated account before releasing the database connection.
	pub(super) async fn targets(&self, user: &str) -> Result<Vec<Target>, PushError> {
		let rows = sqlx::query(
			"SELECT id,endpoint,p256dh,auth FROM push_subscriptions
			WHERE user_id=? AND BINARY user_id=? ORDER BY id LIMIT 50",
		)
		.bind(user)
		.bind(user)
		.fetch_all(self.database.executor())
		.await?;
		rows.into_iter()
			.map(|row| {
				// SQLx marks the configured binary collations as bytes. These fields store validated text.
				Ok(Target {
					id: row.try_get_unchecked("id")?,
					endpoint: row.try_get_unchecked("endpoint")?,
					keys: BrowserKeys {
						p256dh: row.try_get_unchecked("p256dh")?,
						auth: row.try_get_unchecked("auth")?,
					},
				})
			})
			.collect()
	}

	/// Reconciles the attempt with the same owner and keys so a stale response cannot erase a transferred device.
	pub(super) async fn deliver(
		&self,
		user: &str,
		target: Target,
		payload: &[u8],
		tag: Option<&str>,
		ttl: &str,
		urgency: &str,
	) -> bool {
		let Ok(status) = self.post(&target, payload, tag, ttl, urgency).await else {
			return false;
		};
		let statement = match status {
			StatusCode::NOT_FOUND | StatusCode::GONE => "DELETE FROM push_subscriptions",
			status if status.is_success() => {
				"UPDATE push_subscriptions SET last_used_at=UTC_TIMESTAMP(3)"
			}
			_ => return false,
		};
		let sql = format!(
			"{statement} WHERE id=? AND BINARY user_id=? AND BINARY p256dh=? AND BINARY auth=?"
		);
		sqlx::query(&sql)
			.bind(target.id)
			.bind(user)
			.bind(target.keys.p256dh)
			.bind(target.keys.auth)
			.execute(self.database.executor())
			.await
			.is_ok() && status.is_success()
	}
}

/// Spells the same portable endpoint index as the reference implementation.
fn endpoint_hash(value: &str) -> String {
	hex::encode(Sha256::digest(value.as_bytes()))
}

/// Maps only public columns into a device response.
fn device(row: MySqlRow) -> Result<Device, PushError> {
	Ok(Device {
		id: row.try_get_unchecked("id")?,
		label: row.try_get_unchecked("label")?,
		created_at: row.try_get_unchecked("created_iso")?,
		last_used_at: row.try_get_unchecked("used_iso")?,
	})
}
