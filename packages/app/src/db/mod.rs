//! Field-defined ActiveRecord models backed by MariaDB and MySQL through SQLx.
//!
//! The model registry is runtime data, as in db3's TypeScript ActiveRecord.
//! Rust application code may wrap a record in a domain type to expose typed
//! methods; unknown runtime fields remain accessible through `get` and `set`.

mod backup;
mod behavior;
mod connection;
mod dialect;
pub(crate) mod connectivity;
pub mod fields;
pub mod field_settings;
pub mod migrations;
mod model;
mod projection;
mod query;
mod query_executor;
mod query_monitor;
mod record;
pub mod tables;
mod transaction;
mod vector_query;
pub use transaction::{DbTransaction, TransactionScope};

pub use backup::{BackupHandler, BackupNotConfigured, BackupResult};
pub use behavior::{BehaviorFuture, RecordBehavior};
pub use connection::MySqlSettings;
pub use dialect::Dialect;
pub use fields::{FieldError, Value};
pub use model::{Field, Model, RequestPolicy};
pub use projection::{ModelProjectionOptions, ProjectedRow, Projection, ProjectionField};
pub use query::ActiveQuery;
pub use query_executor::QueryExecutor;
pub use query_monitor::{
	query_monitor_options, with_query_monitor_category, QueryEvent, QueryListener,
	QueryMonitor, QueryMonitorOptions, QuerySubscription,
};
pub use record::ActiveRecord;
pub use vector_query::{VectorOrder, VectorSimilarityOptions};

use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlPool, MySqlPoolOptions};
use sqlx::ConnectOptions;

/// Error returned by model definitions, validation, or database operations.
#[derive(Debug)]
pub enum DbError {
	/// A model or field definition is invalid.
	Definition(String),
	/// One or more record fields failed validation before SQL ran.
	Validation(Vec<String>),
	/// Structured field failures without retaining secret input.
	Fields(Vec<FieldError>),
	/// A field name is absent from the model registry.
	UnknownField(String),
	/// A persisted record disappeared before it could be updated or deleted.
	NotFound,
	/// A transaction/savepoint has ended and cannot admit another operation.
	TransactionClosed,
	/// SQLx or the database rejected an operation.
	Sql(sqlx::Error),
}

impl std::fmt::Display for DbError {
	/// Formats errors without exposing database connection details.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Definition(message) => write!(formatter, "invalid model: {message}"),
			Self::Validation(messages) => write!(
				formatter,
				"record validation failed: {}",
				messages.join(", ")
			),
			Self::Fields(errors) => write!(
				formatter,
				"record validation failed: {}",
				errors
					.iter()
					.map(|error| format!("{}: {}", error.field, error.message))
					.collect::<Vec<_>>()
					.join(", ")
			),
			Self::UnknownField(name) => write!(formatter, "unknown model field: {name}"),
			Self::NotFound => write!(formatter, "record not found"),
			Self::TransactionClosed => formatter.write_str("database transaction scope has ended"),
			Self::Sql(_) => write!(formatter, "database operation failed"),
		}
	}
}

impl std::error::Error for DbError {
	/// Preserves the underlying SQLx error for diagnostics at trusted boundaries.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Sql(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for DbError {
	/// Converts SQLx failures without exposing them in public error text.
	fn from(error: sqlx::Error) -> Self {
		Self::Sql(error)
	}
}

/// Application-owned SQLx connection pool for ActiveRecord operations.
#[derive(Clone)]
pub struct Database {
	pool: MySqlPool,
	insert_returns_rows: std::sync::Arc<tokio::sync::OnceCell<bool>>,
	query_monitor: Option<std::sync::Arc<QueryMonitor>>,
	backup_handler: backup::BackupRegistration,
}

impl Database {
	/// Connects a bounded pool to an existing MariaDB or MySQL database.
	pub async fn connect(url: &str, max_connections: u32) -> Result<Self, DbError> {
		let options: MySqlConnectOptions = url.parse()?;
		Self::connect_pool(&options, 0, max_connections.max(1)).await
	}

	/// Opens a UTC database pool with the configured initial and maximum size.
	pub async fn connect_with_settings(settings: &MySqlSettings) -> Result<Self, DbError> {
		let (minimum, maximum) = settings.pool_limits();
		let mut options = MySqlConnectOptions::from_url(settings.url())?;
		if let Some(url::Host::Ipv6(address)) = settings.url().host() {
			options = options.host(&address.to_string());
		}
		Self::connect_pool(&options, minimum, maximum).await
	}

	/// Keeps time conversion and session expressions in UTC across all pool entry points.
	async fn connect_pool(options: &MySqlConnectOptions, minimum: u32, maximum: u32) -> Result<Self, DbError> {
		let options = options.clone().timezone(Some("+00:00".into()));
		let pool = MySqlPoolOptions::new()
			.min_connections(minimum)
			.max_connections(maximum)
			.connect_with(options)
			.await?;
		Ok(Self::from_pool(pool).with_query_monitor(query_monitor::monitor_from_environment()))
	}

	/// Starts an explicit transaction owner; every participating model uses its scope.
	pub async fn begin(&self) -> Result<DbTransaction, DbError> {
		DbTransaction::begin(self).await
	}

	/// Runs one atomic callback and awaits commit or rollback before returning.
	pub async fn transaction<F, Fut, T>(&self, callback: F) -> Result<T, DbError>
	where
		F: FnOnce(TransactionScope) -> Fut,
		Fut: std::future::Future<Output = Result<T, DbError>>,
	{
		transaction::run_callback(self.begin().await?, callback).await
	}

	/// Wraps a pool supplied by a test or host application.
	pub fn from_pool(pool: MySqlPool) -> Self {
		Self {
			pool,
			insert_returns_rows: Default::default(),
			query_monitor: None,
			backup_handler: Default::default(),
		}
	}

	/// Resolves insert syntax once using the actual server on the record's transaction connection.
	pub(super) async fn supports_insert_returning(&self, connection: &mut MySqlConnection) -> Result<bool, DbError> {
		let supported = self.insert_returns_rows.get_or_try_init(|| is_mariadb(connection)).await?;
		Ok(*supported)
	}

	/// Attaches or disables observation explicitly for this application-owned database.
	pub fn with_query_monitor(mut self, monitor: Option<std::sync::Arc<QueryMonitor>>) -> Self {
		self.query_monitor = monitor;
		self
	}

	/// Returns the monitor shared by model, transaction and explicit query operations.
	pub fn query_monitor(&self) -> Option<&std::sync::Arc<QueryMonitor>> {
		self.query_monitor.as_ref()
	}

	/// Executes SQL through the shared pool with observation when configured.
	pub fn executor(&self) -> QueryExecutor<'_, &MySqlPool> {
		QueryExecutor::new(&self.pool, self.query_monitor(), None)
	}

	/// Returns the shared pool for migrations and explicit SQL operations.
	pub fn pool(&self) -> &MySqlPool {
		&self.pool
	}

	/// Waits for all checked-out connections to return and closes the pool.
	pub async fn close(&self) {
		self.pool.close().await;
		if let Some(monitor) = &self.query_monitor {
			monitor.close().await;
		}
	}
}

/// Identifies MariaDB on the connection used for the dialect-specific operation.
async fn is_mariadb(connection: &mut MySqlConnection) -> Result<bool, sqlx::Error> {
	let version: String = sqlx::query_scalar("SELECT VERSION()").fetch_one(connection).await?;
	Ok(version.to_ascii_lowercase().contains("mariadb"))
}

#[cfg(test)]
#[path = "tests/secret_fields.rs"]
mod secret_fields_tests;

#[cfg(test)]
#[path = "tests/query_monitor.rs"]
mod query_monitor_tests;

#[cfg(test)]
#[path = "tests/projection.rs"]
mod projection_tests;

#[cfg(test)]
#[path = "tests/backup.rs"]
mod backup_tests;
