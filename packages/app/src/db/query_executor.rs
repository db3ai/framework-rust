//! SQLx executor adapters that preserve the pool and scoped transaction APIs.

use std::fmt;

use futures_util::{
	future::BoxFuture,
	stream::{self, BoxStream},
	FutureExt, StreamExt,
};
use serde_json::Value;
use sqlx::{
	mysql::{MySqlQueryResult, MySqlRow, MySqlStatement, MySqlTypeInfo},
	Describe, Either, Error, Execute, Executor, MySql,
};

use super::query_monitor::{QueryMonitor, QueryObservation};

/// A normal SQLx executor with optional, database-owned query observation.
pub struct QueryExecutor<'c, E> {
	inner: E,
	monitor: Option<&'c std::sync::Arc<QueryMonitor>>,
	transaction: Option<&'c str>,
	bindings: Option<Vec<Value>>,
}

impl<'c, E> QueryExecutor<'c, E> {
	/// Wraps an existing pool or the exact connection borrowed from a transaction scope.
	pub(super) fn new(
		inner: E,
		monitor: Option<&'c std::sync::Arc<QueryMonitor>>,
		transaction: Option<&'c str>,
	) -> Self {
		Self {
			inner,
			monitor,
			transaction,
			bindings: None,
		}
	}

	/// Supplies optional developer-visible values for SQLx queries whose bindings the application owns.
	pub fn with_bindings(mut self, bindings: Vec<Value>) -> Self {
		self.bindings = Some(bindings);
		self
	}

	/// Adds bindings collected by the record layer only when capture was enabled.
	pub(super) fn with_captured_bindings(mut self, bindings: Option<Vec<Value>>) -> Self {
		self.bindings = bindings;
		self
	}
}

impl<E> fmt::Debug for QueryExecutor<'_, E> {
	/// Describes the wrapper without exposing SQL or connection settings.
	fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
		output.debug_struct("QueryExecutor").finish_non_exhaustive()
	}
}

type Rows<'a> = BoxStream<'a, Result<Either<MySqlQueryResult, MySqlRow>, Error>>;

impl<'c, Inner> Executor<'c> for QueryExecutor<'c, Inner>
where
	Inner: Executor<'c, Database = MySql> + 'c,
{
	type Database = MySql;

	/// Preserves the driver's direct mutation result and its status.
	fn execute<'e, 'q: 'e, Q>(self, query: Q) -> BoxFuture<'e, Result<MySqlQueryResult, Error>>
	where
		'c: 'e,
		Q: 'q + Execute<'q, MySql>,
	{
		let Some(monitor) = self.monitor else {
			return self.inner.execute(query);
		};
		async move {
			let observation = monitor.begin(query.sql(), self.transaction, self.bindings);
			let result = self.inner.execute(query).await;
			observation.finish(result.as_ref().err());
			result
		}
		.boxed()
	}

	/// Observes the completion or terminal error of a driver stream without consuming extra rows.
	fn fetch_many<'e, 'q: 'e, Q>(self, query: Q) -> Rows<'e>
	where
		'c: 'e,
		Q: 'q + Execute<'q, MySql>,
	{
		let Some(monitor) = self.monitor else {
			return self.inner.fetch_many(query);
		};
		stream::once(async move {
			let observation = monitor.begin(query.sql(), self.transaction, self.bindings);
			observe_rows(self.inner.fetch_many(query), observation)
		})
		.flatten()
		.boxed()
	}

	/// Retains success for an empty optional result and records database errors separately.
	fn fetch_optional<'e, 'q: 'e, Q>(
		self,
		query: Q,
	) -> BoxFuture<'e, Result<Option<MySqlRow>, Error>>
	where
		'c: 'e,
		Q: 'q + Execute<'q, MySql>,
	{
		let Some(monitor) = self.monitor else {
			return self.inner.fetch_optional(query);
		};
		async move {
			let observation = monitor.begin(query.sql(), self.transaction, self.bindings);
			let result = self.inner.fetch_optional(query).await;
			observation.finish(result.as_ref().err());
			result
		}
		.boxed()
	}

	/// Retains SQLx statement metadata for callers that explicitly prepare SQL.
	fn prepare_with<'e, 'q: 'e>(
		self,
		sql: &'q str,
		parameters: &'e [MySqlTypeInfo],
	) -> BoxFuture<'e, Result<MySqlStatement<'q>, Error>>
	where
		'c: 'e,
	{
		self.inner.prepare_with(sql, parameters)
	}

	/// Delegates query description directly to the underlying driver.
	fn describe<'e, 'q: 'e>(self, sql: &'q str) -> BoxFuture<'e, Result<Describe<MySql>, Error>>
	where
		'c: 'e,
	{
		self.inner.describe(sql)
	}
}

/// Emits one observation for the terminal result and leaves abandoned streams unreported.
fn observe_rows<'a>(rows: Rows<'a>, observation: QueryObservation) -> Rows<'a> {
	stream::unfold(
		(rows, Some(observation)),
		|(mut rows, mut observation)| async move {
			let current = rows.next().await;
			match &current {
				Some(Ok(_)) => {}
				_ => {
					if let Some(observation) = observation.take() {
						observation
							.finish(current.as_ref().and_then(|result| result.as_ref().err()));
					}
				}
			}
			current.map(|entry| (entry, (rows, observation)))
		},
	)
	.boxed()
}
