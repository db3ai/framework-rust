//! Explicit connection scopes and nested savepoints that never fall back to a pool.

use futures_util::FutureExt;
use sqlx::mysql::{MySqlArguments, MySqlConnection, MySqlQueryResult, MySqlRow};
use sqlx::query::Query;
use sqlx::MySql;
use std::future::Future;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use super::{ActiveQuery, ActiveRecord, Database, DbError, Model, QueryExecutor};

const ACTIVE: u8 = 0;
const COMMITTED: u8 = 1;
const ROLLED_BACK: u8 = 2;
const DROPPED: u8 = 3;
const ENDING: u8 = 4;

struct Frame {
	id: String,
	status: Arc<AtomicU8>,
}
pub(crate) struct State {
	pub(crate) transaction: Option<sqlx::Transaction<'static, MySql>>,
	frames: Vec<Frame>,
}
struct Inner {
	state: tokio::sync::Mutex<State>,
	closed: AtomicBool,
	root_status: Arc<AtomicU8>,
}

/// A cloneable connection capability valid only while its transaction/savepoint owner is alive.
#[derive(Clone)]
pub struct TransactionScope {
	database: Database,
	inner: Arc<Inner>,
	id: String,
	status: Arc<AtomicU8>,
}
impl TransactionScope {
	/// Returns whether this handle still admits operations; it never implies database commit.
	pub fn active(&self) -> bool {
		self.status.load(Ordering::Acquire) == ACTIVE && !self.inner.closed.load(Ordering::Acquire)
	}
	/// Confirms both this savepoint and its outer transaction committed; ending a child alone never permits external publication.
	pub fn committed(&self)->bool {
		self.status.load(Ordering::Acquire)==COMMITTED&&self.inner.root_status.load(Ordering::Acquire)==COMMITTED
	}
	/// Reports a rolled-back or dropped ancestor so newly inserted records cannot claim durability.
	pub fn rolled_back(&self) -> bool {
		matches!(self.status.load(Ordering::Acquire), ROLLED_BACK | DROPPED)
			|| matches!(
				self.inner.root_status.load(Ordering::Acquire),
				ROLLED_BACK | DROPPED
			)
	}
	/// Returns the owning pool only for explicitly separate application operations.
	pub fn database(&self) -> &Database {
		&self.database
	}
	/// Associates SQL emitted on this scope with its explicit transaction owner.
	pub(super) fn id(&self) -> &str {
		&self.id
	}
	/// Creates a record permanently bound to this explicit transaction scope.
	pub fn create(&self, model: &Arc<Model>) -> Result<ActiveRecord, DbError> {
		if !self.active() {
			return Err(DbError::TransactionClosed);
		}
		Ok(model.create_in(self))
	}
	/// Starts a field-aware query permanently bound to this connection scope.
	pub fn query(&self, model: &Arc<Model>) -> Result<ActiveQuery, DbError> {
		if !self.active() {
			return Err(DbError::TransactionClosed);
		}
		Ok(model.query_in(self))
	}
	/// Executes an explicitly prepared raw query on this scope's connection.
	pub async fn execute<'q>(
		&self,
		query: Query<'q, MySql, MySqlArguments>,
	) -> Result<MySqlQueryResult, DbError> {
		let mut state = self.lock().await?;
		Ok(query.execute(self.executor(&mut state)?).await?)
	}
	/// Fetches owned rows through this exact connection without leaking its borrow.
	pub async fn fetch_all<'q>(
		&self,
		query: Query<'q, MySql, MySqlArguments>,
	) -> Result<Vec<MySqlRow>, DbError> {
		let mut state = self.lock().await?;
		Ok(query.fetch_all(self.executor(&mut state)?).await?)
	}
	/// Fetches one row while retaining normal SQLx missing-row behavior.
	pub async fn fetch_one<'q>(
		&self,
		query: Query<'q, MySql, MySqlArguments>,
	) -> Result<MySqlRow, DbError> {
		let mut state = self.lock().await?;
		Ok(query.fetch_one(self.executor(&mut state)?).await?)
	}
	/// Fetches an optional row on this exact scope, honoring savepoint ownership and closure.
	pub async fn fetch_optional<'q>(
		&self,
		query: Query<'q, MySql, MySqlArguments>,
	) -> Result<Option<MySqlRow>, DbError> {
		let mut state = self.lock().await?;
		Ok(query.fetch_optional(self.executor(&mut state)?).await?)
	}

	/// Observes statements while the borrower retains ownership of the exact transaction session.
	pub(super) fn executor<'c>(&'c self, state: &'c mut State) -> Result<QueryExecutor<'c, &'c mut MySqlConnection>, DbError> {
		let transaction = state.transaction.as_mut().ok_or(DbError::TransactionClosed)?;
		Ok(QueryExecutor::new(&mut **transaction, self.database.query_monitor(), Some(&self.id)))
	}
	/// Opens a nested owner, rejecting accidental concurrent use of its ancestor scope.
	pub async fn begin(&self) -> Result<DbTransaction, DbError> {
		let mut state = self.lock().await?;
		let id = ulid::Ulid::new().to_string();
		let name = savepoint(&id);
		sqlx::query(&format!("SAVEPOINT `{name}`"))
			.execute(
				&mut **state
					.transaction
					.as_mut()
					.ok_or(DbError::TransactionClosed)?,
			)
			.await?;
		let status = Arc::new(AtomicU8::new(ACTIVE));
		state.frames.push(Frame {
			id: id.clone(),
			status: Arc::clone(&status),
		});
		Ok(DbTransaction {
			scope: Self {
				database: self.database.clone(),
				inner: Arc::clone(&self.inner),
				id,
				status,
			},
			root: false,
			finished: false,
		})
	}
	/// Runs an explicitly nested atomic operation and awaits rollback on error or panic.
	pub async fn transaction<F, Fut, T>(&self, callback: F) -> Result<T, DbError>
	where
		F: FnOnce(TransactionScope) -> Fut,
		Fut: Future<Output = Result<T, DbError>>,
	{
		run_callback(self.begin().await?, callback).await
	}
	/// Validates liveness and repairs dropped child savepoints before ancestor admission.
	pub(crate) async fn lock(&self) -> Result<tokio::sync::MutexGuard<'_, State>, DbError> {
		if !self.active() {
			return Err(DbError::TransactionClosed);
		}
		let mut state = self.inner.state.lock().await;
		if !self.active() {
			return Err(DbError::TransactionClosed);
		}
		if let Err(error) = recover_dropped(&mut state).await {
			self.inner.closed.store(true, Ordering::Release);
			for frame in &state.frames {
				frame.status.store(DROPPED, Ordering::Release);
			}
			state.frames.clear();
			drop(state.transaction.take());
			return Err(error);
		}
		if state.frames.last().is_none_or(|frame| frame.id != self.id) {
			return Err(DbError::Definition(
				"transaction scope has an active nested savepoint".into(),
			));
		}
		Ok(state)
	}
}

/// Unique owner of one transaction/savepoint; dropping it revokes all matching scope handles.
pub struct DbTransaction {
	scope: TransactionScope,
	root: bool,
	finished: bool,
}
impl DbTransaction {
	/// Starts one real pooled connection transaction with an independent owner.
	pub(crate) async fn begin(database: &Database) -> Result<Self, DbError> {
		let transaction = database.pool().begin().await?;
		let id = ulid::Ulid::new().to_string();
		let status = Arc::new(AtomicU8::new(ACTIVE));
		let inner = Arc::new(Inner {
			state: tokio::sync::Mutex::new(State {
				transaction: Some(transaction),
				frames: vec![Frame {
					id: id.clone(),
					status: Arc::clone(&status),
				}],
			}),
			closed: AtomicBool::new(false),
			root_status: Arc::clone(&status),
		});
		Ok(Self {
			scope: TransactionScope {
				database: database.clone(),
				inner,
				id,
				status,
			},
			root: true,
			finished: false,
		})
	}
	/// Returns a cloneable scoped capability without sharing commit/rollback authority.
	pub fn scope(&self) -> TransactionScope {
		self.scope.clone()
	}
	/// Commits only after all started operations finish; active child owners cause rollback/error.
	pub async fn commit(mut self) -> Result<(), DbError> {
		let result = self.finish(true).await;
		self.finished = true;
		result
	}
	/// Rolls back this transaction or savepoint and awaits server acknowledgement.
	pub async fn rollback(mut self) -> Result<(), DbError> {
		let result = self.finish(false).await;
		self.finished = true;
		result
	}
	/// Ends the owned scope while refusing to commit an unresolved nested operation.
	async fn finish(&mut self, commit: bool) -> Result<(), DbError> {
		if self
			.scope
			.status
			.compare_exchange(ACTIVE, ENDING, Ordering::AcqRel, Ordering::Acquire)
			.is_err()
		{
			return Err(DbError::TransactionClosed);
		}
		if self.root {
			self.scope.inner.closed.store(true, Ordering::Release);
		}
		let mut state = self.scope.inner.state.lock().await;
		if self.root {
			let unresolved = state.frames.len() != 1;
			for frame in &state.frames {
				if frame.id != self.scope.id {
					frame.status.store(DROPPED, Ordering::Release);
				}
			}
			state.frames.clear();
			let transaction = state.transaction.take().ok_or(DbError::TransactionClosed)?;
			drop(state);
			let result = if commit && !unresolved {
				transaction.commit().await
			} else {
				transaction.rollback().await
			};
			self.scope.status.store(
				if result.is_ok() {
					if commit && !unresolved {
						COMMITTED
					} else {
						ROLLED_BACK
					}
				} else {
					DROPPED
				},
				Ordering::Release,
			);
			result?;
			if commit && unresolved {
				return Err(DbError::Definition(
					"finish child savepoints before committing their transaction".into(),
				));
			}
			return Ok(());
		}
		let index = state
			.frames
			.iter()
			.position(|frame| frame.id == self.scope.id)
			.ok_or(DbError::TransactionClosed)?;
		let unresolved = index + 1 != state.frames.len();
		let name = savepoint(&self.scope.id);
		let result = async {
			let transaction = state
				.transaction
				.as_mut()
				.ok_or(DbError::TransactionClosed)?;
			if !commit || unresolved {
				sqlx::query(&format!("ROLLBACK TO SAVEPOINT `{name}`"))
					.execute(&mut **transaction)
					.await?;
			}
			sqlx::query(&format!("RELEASE SAVEPOINT `{name}`"))
				.execute(&mut **transaction)
				.await?;
			Ok::<(), DbError>(())
		}
		.await;
		if result.is_err() {
			self.scope.inner.closed.store(true, Ordering::Release);
			for frame in &state.frames {
				frame.status.store(DROPPED, Ordering::Release);
			}
			state.frames.clear();
			let transaction = state.transaction.take();
			drop(state);
			if let Some(transaction) = transaction {
				let _ = transaction.rollback().await;
			}
			self.scope.status.store(DROPPED, Ordering::Release);
			return result;
		}
		for frame in &state.frames[index + 1..] {
			frame.status.store(DROPPED, Ordering::Release);
		}
		state.frames.truncate(index);
		self.scope.status.store(
			if commit && !unresolved {
				COMMITTED
			} else {
				ROLLED_BACK
			},
			Ordering::Release,
		);
		if commit && unresolved {
			return Err(DbError::Definition(
				"finish nested child savepoints before commit".into(),
			));
		}
		Ok(())
	}
}
impl Drop for DbTransaction {
	/// Revokes admission immediately and rolls back owned work without retaining a live orphan scope.
	fn drop(&mut self) {
		if self.finished {
			return;
		}
		self.scope.status.store(DROPPED, Ordering::Release);
		if self.root {
			self.scope.inner.closed.store(true, Ordering::Release);
			if let Ok(mut state) = self.scope.inner.state.try_lock() {
				for frame in &state.frames {
					frame.status.store(DROPPED, Ordering::Release);
				}
				state.frames.clear();
				state.transaction.take();
				return;
			}
		}
		let inner = Arc::clone(&self.scope.inner);
		let root = self.root;
		if let Ok(runtime) = tokio::runtime::Handle::try_current() {
			runtime.spawn(async move {
				let mut state = inner.state.lock().await;
				if root {
					for frame in &state.frames {
						frame.status.store(DROPPED, Ordering::Release);
					}
					state.frames.clear();
					let transaction = state.transaction.take();
					drop(state);
					if let Some(transaction) = transaction {
						let _ = transaction.rollback().await;
					}
				} else if recover_dropped(&mut state).await.is_err() {
					inner.closed.store(true, Ordering::Release);
					state.transaction.take();
					state.frames.clear();
				}
			});
		}
	}
}

/// Recovers the earliest dropped nested owner, revoking any descendants before parent queries.
async fn recover_dropped(state: &mut State) -> Result<(), DbError> {
	if let Some(index) = state
		.frames
		.iter()
		.enumerate()
		.skip(1)
		.find(|(_, frame)| frame.status.load(Ordering::Acquire) == DROPPED)
		.map(|(index, _)| index)
	{
		let name = savepoint(&state.frames[index].id);
		let transaction = state
			.transaction
			.as_mut()
			.ok_or(DbError::TransactionClosed)?;
		sqlx::query(&format!("ROLLBACK TO SAVEPOINT `{name}`"))
			.execute(&mut **transaction)
			.await?;
		sqlx::query(&format!("RELEASE SAVEPOINT `{name}`"))
			.execute(&mut **transaction)
			.await?;
		for frame in &state.frames[index..] {
			frame.status.store(DROPPED, Ordering::Release);
		}
		state.frames.truncate(index);
	}
	Ok(())
}
/// Derives a trusted SQL identifier from an internally generated ULID.
fn savepoint(id: &str) -> String {
	format!("db3_savepoint_{id}")
}
/// Awaits normal error/panic cleanup before exposing the callback outcome to its caller.
pub(crate) async fn run_callback<F, Fut, T>(owner: DbTransaction, callback: F) -> Result<T, DbError>
where
	F: FnOnce(TransactionScope) -> Fut,
	Fut: Future<Output = Result<T, DbError>>,
{
	let result = AssertUnwindSafe(async { callback(owner.scope()).await })
		.catch_unwind()
		.await;
	match result {
		Ok(Ok(value)) => {
			owner.commit().await?;
			Ok(value)
		}
		Ok(Err(error)) => {
			let _ = owner.rollback().await;
			Err(error)
		}
		Err(panic) => {
			let _ = owner.rollback().await;
			resume_unwind(panic)
		}
	}
}
