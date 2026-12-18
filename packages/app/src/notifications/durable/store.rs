//! History and preferences for the durable notification coordinator.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Executor, MySql, Row};

use super::{
	name_valid, DurableNotificationError, DurableNotifications, NotificationError,
	NotificationLevel,
};
use crate::db::Database;

pub(super) const TABLE: &str = "db3_notification_deliveries";
const PREFERENCES: &str = "db3_notification_preferences";

/// The retained provider handoff and delivery state for one recipient and channel.
#[derive(Debug)]
pub struct NotificationRecord {
	pub id: String,
	pub user_id: String,
	pub kind: String,
	pub key: Option<String>,
	pub channel: String,
	pub address: String,
	pub content: Option<Value>,
	pub status: String,
	pub in_app_id: Option<String>,
	pub reference: Option<String>,
	pub error: Option<String>,
}

/// Borrowed content written by the coordinator before handing work to a provider.
pub(super) struct NewRecord<'a> {
	pub user_id: &'a str,
	pub kind: &'a str,
	pub key: Option<&'a str>,
	pub channel: &'a str,
	pub address: &'a str,
	pub content: Option<Value>,
	pub status: &'a str,
	pub in_app_id: Option<&'a str>,
	pub reference: Option<&'a str>,
}

impl DurableNotifications {
	/// Installs the additive service schema during explicit application maintenance.
	pub async fn install_schema(database: &Database) -> Result<(), DurableNotificationError> {
		sqlx::query(
			"CREATE TABLE IF NOT EXISTS db3_notification_preferences (
			user_id VARCHAR(255) COLLATE utf8mb4_bin PRIMARY KEY,
			level VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			updated_at DATETIME(3) NOT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		)
		.execute(database.executor())
		.await?;
		sqlx::query(
			"CREATE TABLE IF NOT EXISTS db3_notification_deliveries (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
			type VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			occurrence_key VARCHAR(255) COLLATE utf8mb4_bin NULL,
			channel VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			address VARCHAR(320) NOT NULL,
			content JSON NULL,
			status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			in_app_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			reference VARCHAR(255) NULL,
			error VARCHAR(1000) NULL,
			sent_at DATETIME(3) NULL,
			created_at DATETIME(3) NOT NULL,
			updated_at DATETIME(3) NOT NULL,
			UNIQUE KEY notification_item_channel (in_app_id,channel),
			INDEX notification_recipient (user_id,type,id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		)
		.execute(database.executor())
		.await?;
		Ok(())
	}

	/// Reads the trusted account's preference, defaulting to all channels.
	pub async fn level(
		&self,
		user_id: &str,
	) -> Result<NotificationLevel, DurableNotificationError> {
		let row = sqlx::query(&format!("SELECT level FROM {PREFERENCES} WHERE user_id=?"))
			.bind(user_id)
			.fetch_optional(self.database().executor())
			.await?;
		let level = match row {
			Some(row) => row.try_get_unchecked::<String, _>("level")?,
			None => return Ok(NotificationLevel::Everything),
		};
		Ok(match level.as_str() {
			"inApp" => NotificationLevel::InApp,
			"important" => NotificationLevel::Important,
			_ => NotificationLevel::Everything,
		})
	}

	/// Stores the recipient's current notification preference with an atomic upsert.
	pub async fn set_level(
		&self,
		user_id: &str,
		level: NotificationLevel,
	) -> Result<NotificationLevel, DurableNotificationError> {
		let user = self
			.services
			.auth
			.find_user(user_id)
			.await
			.map_err(|_| {
				DurableNotificationError::Recipient(NotificationError::RecipientUnavailable)
			})?
			.ok_or(DurableNotificationError::Recipient(
				NotificationError::RecipientUnavailable,
			))?;
		let value = match level {
			NotificationLevel::Everything => "everything",
			NotificationLevel::Important => "important",
			NotificationLevel::InApp => "inApp",
		};
		sqlx::query(&format!(
			"INSERT INTO {PREFERENCES} (user_id,level,updated_at) VALUES (?,?,UTC_TIMESTAMP(3))
			ON DUPLICATE KEY UPDATE level=VALUES(level),updated_at=VALUES(updated_at)"
		))
		.bind(&user.id)
		.bind(value)
		.execute(self.database().executor())
		.await?;
		Ok(level)
	}

	/// Reads a bounded history page for the trusted user and requested notification type.
	pub async fn history(
		&self,
		user_id: &str,
		kind: &str,
		limit: u32,
	) -> Result<Vec<NotificationRecord>, DurableNotificationError> {
		if user_id.is_empty() || !name_valid(kind, 120) || !(1..=100).contains(&limit) {
			return Err(DurableNotificationError::Invalid);
		}
		let rows = sqlx::query(&format!("SELECT id,user_id,type,occurrence_key,channel,address,content,
			status,in_app_id,reference,error FROM {TABLE} WHERE user_id=? AND type=? ORDER BY id DESC LIMIT ?"))
			.bind(user_id).bind(kind).bind(limit).fetch_all(self.database().executor()).await?;
		rows.into_iter()
			.map(|row| {
				let content: Option<String> = row.try_get_unchecked("content")?;
				Ok(NotificationRecord {
					id: row.try_get_unchecked("id")?,
					user_id: row.try_get_unchecked("user_id")?,
					kind: row.try_get_unchecked("type")?,
					key: row.try_get_unchecked("occurrence_key")?,
					channel: row.try_get_unchecked("channel")?,
					address: row.try_get_unchecked("address")?,
					content: content
						.map(|value| serde_json::from_str(&value))
						.transpose()
						.map_err(|error| {
							DurableNotificationError::Database(sqlx::Error::Decode(Box::new(error)))
						})?,
					status: row.try_get_unchecked("status")?,
					in_app_id: row.try_get_unchecked("in_app_id")?,
					reference: row.try_get_unchecked("reference")?,
					error: row.try_get_unchecked("error")?,
				})
			})
			.collect()
	}

	/// Prunes completed history before the cutoff while retaining active follow-ups.
	pub async fn prune(&self, before: DateTime<Utc>) -> Result<u64, DurableNotificationError> {
		Ok(sqlx::query(&format!(
			"DELETE FROM {TABLE} WHERE created_at<? AND status IN ('sent','failed','skipped')"
		))
		.bind(before.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
		.execute(self.database().executor())
		.await?
		.rows_affected())
	}
}

/// Inserts the first history record per inbox item and channel, or creates a new direct-send record.
pub(super) async fn insert<'connection>(
	executor: impl Executor<'connection, Database = MySql>,
	record: &NewRecord<'_>,
) -> Result<String, sqlx::Error> {
	let id = ulid::Ulid::new().to_string();
	sqlx::query(&format!("INSERT INTO {TABLE}
		(id,user_id,type,occurrence_key,channel,address,content,status,in_app_id,reference,sent_at,created_at,updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,IF(?='sent',UTC_TIMESTAMP(3),NULL),UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))
		ON DUPLICATE KEY UPDATE id=id"))
		.bind(&id).bind(record.user_id).bind(record.kind).bind(record.key).bind(record.channel)
		.bind(record.address).bind(record.content.as_ref().map(Value::to_string)).bind(record.status)
		.bind(record.in_app_id).bind(record.reference).bind(record.status).execute(executor).await?;
	Ok(id)
}
