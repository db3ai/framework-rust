//! Additive invoice schema shared with the Go edition.

use crate::db::Database;

use super::BillingError;

/// Installs invoice storage under the application's migration role.
pub(super) async fn install(database: &Database) -> Result<(), BillingError> {
	for statement in [
		"CREATE TABLE IF NOT EXISTS db3_billing_invoice_accounts (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			owner_id VARBINARY(1020) NOT NULL UNIQUE,
			customer_id VARBINARY(1020) NULL UNIQUE,
			complimentary BOOLEAN NOT NULL DEFAULT 0,
			created_ms BIGINT NOT NULL
		) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS db3_billing_invoices (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			account_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			month CHAR(7) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			period_start_ms BIGINT NOT NULL,
			state VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			amount BIGINT UNSIGNED NOT NULL,
			currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			line_items JSON NOT NULL,
			routed_customer_id VARBINARY(1020) NULL,
			provider_id VARBINARY(1020) NULL UNIQUE,
			pay_url VARCHAR(2048) NULL,
			complimentary BOOLEAN NOT NULL,
			paid_ms BIGINT NULL,
			created_ms BIGINT NOT NULL,
			UNIQUE KEY (account_id,month),
			INDEX (month,state)
		) ENGINE=InnoDB",
		"ALTER TABLE db3_billing_invoice_accounts
			ADD COLUMN IF NOT EXISTS standing VARCHAR(9) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'none',
			ADD COLUMN IF NOT EXISTS card_summary JSON NULL,
			ADD COLUMN IF NOT EXISTS first_paid_ms BIGINT NULL,
			ADD COLUMN IF NOT EXISTS past_due_ms BIGINT NULL,
			ADD COLUMN IF NOT EXISTS spend_limit BIGINT UNSIGNED NULL,
			ADD COLUMN IF NOT EXISTS suspension_reason VARCHAR(30) CHARACTER SET ascii COLLATE ascii_bin NULL",
		"ALTER TABLE db3_billing_invoices ADD INDEX IF NOT EXISTS by_account_state (account_id,state)",
		"CREATE TABLE IF NOT EXISTS db3_billing_events (
			event_id VARBINARY(1020) NOT NULL PRIMARY KEY,
			event_type VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			event_payload JSON NOT NULL,
			received_ms BIGINT NOT NULL,
			processed_ms BIGINT NULL,
			last_error VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL
		) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS db3_billing_credit_purchases (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			account_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			checkout_id VARBINARY(1020) NOT NULL UNIQUE,
			provider_id VARBINARY(1020) NOT NULL UNIQUE,
			customer_id VARBINARY(1020) NOT NULL,
			state VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			amount BIGINT UNSIGNED NOT NULL,
			currency CHAR(3) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			wallet VARBINARY(1020) NOT NULL,
			bucket VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			credits INT UNSIGNED NOT NULL,
			paid_ms BIGINT NOT NULL,
			INDEX (account_id,paid_ms,id)
		) ENGINE=InnoDB",
		"ALTER TABLE db3_billing_credit_purchases
			MODIFY COLUMN checkout_id VARBINARY(1020) NULL,
			MODIFY COLUMN provider_id VARBINARY(1020) NULL,
			MODIFY COLUMN paid_ms BIGINT NULL,
			ADD COLUMN IF NOT EXISTS request_key VARBINARY(764) NULL,
			ADD COLUMN IF NOT EXISTS pack_key VARBINARY(1020) NULL,
			ADD COLUMN IF NOT EXISTS description TEXT NULL,
			ADD COLUMN IF NOT EXISTS created_ms BIGINT NULL,
			ADD COLUMN IF NOT EXISTS pay_url VARCHAR(2048) NULL,
			ADD UNIQUE INDEX IF NOT EXISTS by_pack_request (account_id,request_key)",
		"ALTER TABLE db3_billing_credit_purchases
			ADD COLUMN IF NOT EXISTS auto_trigger BINARY(32) NULL,
			ADD UNIQUE INDEX IF NOT EXISTS by_auto_trigger (account_id,auto_trigger),
			ADD INDEX IF NOT EXISTS by_pending_wallet (account_id,bucket,wallet,state)",
		"ALTER TABLE db3_billing_invoice_accounts ADD COLUMN IF NOT EXISTS plan_key VARBINARY(1020) NULL",
		"ALTER TABLE db3_billing_invoices
			MODIFY COLUMN month CHAR(7) CHARACTER SET ascii COLLATE ascii_bin NULL,
			ADD COLUMN IF NOT EXISTS checkout_id VARBINARY(1020) NULL UNIQUE,
			ADD COLUMN IF NOT EXISTS plan_notified_ms BIGINT NULL",
	] {
		sqlx::query(statement).execute(database.executor()).await?;
	}
	Ok(())
}
