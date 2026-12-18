//! Durable provider submission for a private Notes recovery proof.

use db3_app::auth::{AuthError, Identity};
use db3_app::mail::{Mail, MailAddress, MailMessage};
use db3_app::security::Security;
use serde::{Deserialize, Serialize};
use sqlx::{Executor, MySql};

use super::{DemoResult, DemoServices};

/// Fixed provider configuration used when a queued recovery is first prepared.
pub(super) struct RecoveryMailer {
	pub provider: String,
	pub sender: Mail,
	pub from: String,
	pub cipher: Security,
	pub reset_url: String,
}

#[derive(Deserialize, Serialize)]
struct PreparedRecovery {
	user_id: String,
	token: String,
	message: MailMessage,
}

impl RecoveryMailer {
	/// Sends the immutable message after checking that its proof still belongs to the current account.
	pub(super) async fn deliver(
		&self,
		services: &DemoServices,
		email: &str,
		receipt: &str,
	) -> DemoResult {
		let pool = services.database.pool();
		sqlx::query(
			"DELETE FROM notes_recovery_deliveries
			WHERE deadline_at<=UTC_TIMESTAMP(3) ORDER BY deadline_at LIMIT 64",
		)
		.execute(pool)
		.await?;
		let user = services
			.auth
			.find_by_email(email)
			.await?
			.filter(|user| user.email == email);
		let Some(prepared) = self.prepare(services, user.as_ref(), receipt).await? else {
			return Ok(());
		};
		if let Some(user) = user.filter(|user| user.id == prepared.user_id) {
			if services
				.auth
				.is_password_reset_token_usable(&user, &prepared.token)
				.await?
			{
				self.sender.send(prepared.message).await?;
			}
		}
		settle(pool, receipt).await?;
		Ok(())
	}

	/// Issues exactly one proof and commits its sealed provider body on the same connection.
	async fn prepare(
		&self,
		services: &DemoServices,
		user: Option<&Identity>,
		receipt: &str,
	) -> DemoResult<Option<PreparedRecovery>> {
		// A failed seal leaves no proof. Competing worker attempts reuse the committed message.
		let mut transaction = services.database.pool().begin().await?;
		let Some(sealed) = sqlx::query_scalar::<_, Option<String>>(
			"SELECT sealed FROM notes_recovery_deliveries WHERE id=? AND settled=0 AND deadline_at>UTC_TIMESTAMP(3) FOR UPDATE",
		).bind(receipt).fetch_optional(&mut *transaction).await? else {
			return Ok(None);
		};
		let Some(user) = user else {
			settle(&mut *transaction, receipt).await?;
			transaction.commit().await?;
			return Ok(None);
		};
		let binding = format!("notes.recovery-mail/{}/{}", self.provider, receipt);
		if let Some(sealed) = sealed {
			let plaintext = self.cipher.decrypt(&sealed, binding.as_bytes())?;
			let prepared = serde_json::from_slice(&plaintext)?;
			transaction.commit().await?;
			return Ok(Some(prepared));
		}
		let proof = match services
			.auth
			.create_password_reset_token_in_transaction(&mut transaction, user)
			.await
		{
			Ok(proof) => proof,
			Err(AuthError::Unauthenticated) => {
				settle(&mut *transaction, receipt).await?;
				transaction.commit().await?;
				return Ok(None);
			}
			Err(error) => return Err(error.into()),
		};
		let prepared = PreparedRecovery {
			user_id: proof.user.id,
			message: MailMessage {
				to: vec![MailAddress::Address(proof.user.email)],
				from: Some(MailAddress::Address(self.from.clone())),
				subject: "Notes password recovery".into(),
				text: Some(format!(
					"Open {} and enter this one-time Notes password reset code:\n{}\n",
					self.reset_url, proof.token
				)),
				idempotency_key: Some(format!("notes/recovery/{receipt}")),
				..Default::default()
			},
			token: proof.token,
		};
		let sealed = self
			.cipher
			.encrypt(&serde_json::to_vec(&prepared)?, binding.as_bytes())?;
		sqlx::query("UPDATE notes_recovery_deliveries SET sealed=? WHERE id=?")
			.bind(sealed)
			.bind(receipt)
			.execute(&mut *transaction)
			.await?;
		transaction.commit().await?;
		Ok(Some(prepared))
	}
}

/// Marks the admission terminal and drops the encrypted message once it has no delivery work left.
async fn settle<'e>(
	connection: impl Executor<'e, Database = MySql>,
	receipt: &str,
) -> Result<(), sqlx::Error> {
	sqlx::query("UPDATE notes_recovery_deliveries SET sealed=NULL,settled=1 WHERE id=?")
		.bind(receipt)
		.execute(connection)
		.await?;
	Ok(())
}
