//! Prepaid accounting for selected durable agents.

use super::agent_credit_budget::AgentCreditBudget;
use super::{AiError, AiStore, CallContext, ErrorKind, QueuedRun};
use crate::billing::{Credits, Wallet};
use sqlx::{MySql, Transaction};
use std::sync::Arc;

/// Identifies an AI submission refused by its prepaid wallet.
pub const AI_CREDITS_EXHAUSTED_CODE: &str = "ai_credits_exhausted";

type ResolveWallet = dyn Fn(&str, &str, Option<&str>) -> Option<Wallet> + Send + Sync;
type CreditAdmission = dyn Fn(&str, &str, Option<&str>) -> bool + Send + Sync;

/// Checks prepaid admission and accounts for the saved provider cost of agents.
pub struct AgentCredits {
	credits: Arc<Credits>,
	wallet: Box<ResolveWallet>,
	max_per_run: u32,
	starts_without_credits: Option<Box<CreditAdmission>>,
}

/// Retains the original name for the shared agent credit policy.
pub type QueuedCredits = AgentCredits;

impl AgentCredits {
	/// Selects a payer from the trusted agent name, actor and scope. The selector must
	/// be deterministic and run without database access because admission owns a transaction.
	pub fn new<F>(credits: Arc<Credits>, wallet: F) -> Self
	where
		F: Fn(&str, &str, Option<&str>) -> Option<Wallet> + Send + Sync + 'static,
	{
		Self {
			credits,
			wallet: Box::new(wallet),
			max_per_run: 0,
			starts_without_credits: None,
		}
	}

	/// Sets the maximum quoted credits per run. Zero uses the wallet balance.
	pub fn with_max_per_run(mut self, max_per_run: u32) -> Self {
		self.max_per_run = max_per_run;
		self
	}

	/// Selects trusted cleanup runs that skip prepaid admission and built-in holds.
	/// Saved provider usage is still settled on the selected wallet, including debt.
	/// The selector must be deterministic and run without database access.
	pub fn with_starts_without_credits<F>(mut self, select: F) -> Self
	where
		F: Fn(&str, &str, Option<&str>) -> bool + Send + Sync + 'static,
	{
		self.starts_without_credits = Some(Box::new(select));
		self
	}

	/// Evaluates the cleanup policy from the registered agent and the authorized actor and scope.
	pub(super) fn starts_without_credits(&self, agent: &str, user: &str, scope: Option<&str>) -> bool {
		self.starts_without_credits.as_ref().is_some_and(|select| select(agent, user, scope))
	}

	/// Selects the scope's payer from the authenticated application context.
	pub(super) fn wallet(&self, agent: &str, user: &str, scope: Option<&str>) -> Option<Wallet> {
		(self.wallet)(agent, user, scope)
	}

	/// Binds trusted root and wallet identities to the managed provider transport.
	pub(super) fn provider_budget(
		&self,
		store: &Arc<AiStore>,
		wallet: Wallet,
		root: &str,
		context: &CallContext,
	) -> Arc<AgentCreditBudget> {
		Arc::new(AgentCreditBudget::new(
			Arc::clone(&self.credits),
			wallet,
			self.max_per_run,
			Arc::clone(store),
			root.to_owned(),
			context.clone(),
		))
	}

	/// Checks the balance only while admitting a new authorized submission.
	pub(super) async fn admit(
		&self,
		tx: &mut Transaction<'_, MySql>,
		run: &QueuedRun,
	) -> Result<(), AiError> {
		if self.starts_without_credits(&run.agent, &run.user, run.scope.as_deref()) {
			return Ok(());
		}
		if let Some(wallet) = self.wallet(&run.agent, &run.user, run.scope.as_deref()) {
			self.admit_wallet(tx, &wallet).await?;
		}
		Ok(())
	}

	/// Checks the payer's spendable credits in the caller's admission transaction.
	pub(super) async fn admit_wallet(
		&self,
		tx: &mut Transaction<'_, MySql>,
		wallet: &Wallet,
	) -> Result<(), AiError> {
		let allowed = self
			.credits
			.can_start_in_transaction(tx, wallet)
			.await
			.map_err(|error| AiError::new(ErrorKind::Persistence, error.to_string()))?;
		if !allowed {
			let mut error = AiError::new(ErrorKind::Request, "Not enough AI credits.");
			error.code = Some(AI_CREDITS_EXHAUSTED_CODE.into());
			return Err(error);
		}
		Ok(())
	}

	/// Applies the queued agent's credit policy to its saved root and scope.
	pub(super) async fn settle(
		&self,
		store: &AiStore,
		run: &QueuedRun,
		context: &CallContext,
	) -> Result<Option<u32>, AiError> {
		let Some(wallet) = self.wallet(&run.agent, &run.user, run.scope.as_deref()) else {
			return Ok(None);
		};
		self.settle_saved(store, &wallet, &run.agent, &run.id, context)
			.await.map(Some)
	}

	/// Raises the stable root receipt to the cumulative known provider cost.
	pub(super) async fn settle_saved(
		&self,
		store: &AiStore,
		wallet: &Wallet,
		agent: &str,
		root: &str,
		context: &CallContext,
	) -> Result<u32, AiError> {
		let known_usd = store.run_cost_summary(root, context).await?.known_cost_usd;
		let total = self
			.credits
			.for_cost(&wallet.bucket, known_usd * 100.0)
			.map_err(|error| AiError::new(ErrorKind::Configuration, error.to_string()))?;
		let source = agent
			.split('.')
			.next()
			.filter(|part| !part.is_empty())
			.unwrap_or(agent);
		self.credits
			.settle(wallet, &format!("ai-run:{root}"), source, total)
			.await
			.map_err(|_| AiError::new(ErrorKind::Persistence, "AI credit settlement is pending"))?;
		Ok(total)
	}
}
