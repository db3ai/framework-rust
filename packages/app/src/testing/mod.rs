//! Shared integration-fixture support, compiled only by service-owned test targets.
//!
//! This module is test infrastructure, not a product service or a public library API.
//! Real, uniquely owned MariaDB fixtures with cleanup after ordinary failures and panics.

#![allow(dead_code)]

use std::future::Future;
use std::panic::{resume_unwind, AssertUnwindSafe};

use db3_app::db::Database;
use futures_util::FutureExt;
use sqlx::mysql::MySqlPool;
use tokio::sync::{Semaphore, SemaphorePermit};

/// Bounds independent schema/pool fixtures while preserving concurrency inside every case.
static DATABASE_FIXTURES: Semaphore = Semaphore::const_new(4);

/// Error result convenient for integration cases that exercise several services.
pub type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

/// One disposable schema and its independently owned administrator connection pool.
pub struct TestDatabase {
	name: String,
	url: String,
	database: Database,
	admin: MySqlPool,
	/// Retains the shared test-infrastructure slot until asynchronous cleanup finishes.
	_capacity: SemaphorePermit<'static>,
}

impl TestDatabase {
	/// Creates a unique localhost schema; missing infrastructure is an explicit failure.
	pub async fn new(label: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
		let capacity = DATABASE_FIXTURES
			.acquire()
			.await
			.expect("test fixture admission remains open");
		let base = std::env::var("DB3_TEST_DATABASE_URL").map_err(|_| {
			"DB3_TEST_DATABASE_URL must name a local disposable-database test account"
		})?;
		let mut url = url::Url::parse(&base)?;
		if !matches!(
			url.host_str(),
			Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
		) {
			return Err("integration tests require an explicit localhost database".into());
		}
		if !label
			.bytes()
			.all(|byte| byte.is_ascii_lowercase() || byte == b'_')
			|| label.len() > 16
		{
			return Err(
				"test label must be at most sixteen lowercase ASCII letters/underscores".into(),
			);
		}
		url.set_path("/mysql");
		let admin = MySqlPool::connect(url.as_str()).await?;
		let name = format!(
			"db3_rust_test_{label}_{}",
			ulid::Ulid::new().to_string().to_lowercase()
		);
		sqlx::query(&format!("CREATE DATABASE `{name}`"))
			.execute(&admin)
			.await?;
		url.set_path(&format!("/{name}"));
		let database = match Database::connect(url.as_str(), 16).await {
			Ok(database) => database,
			Err(error) => {
				sqlx::query(&format!("DROP DATABASE `{name}`"))
					.execute(&admin)
					.await?;
				admin.close().await;
				return Err(Box::new(error));
			}
		};
		Ok(Self {
			name,
			url: url.into(),
			database,
			admin,
			_capacity: capacity,
		})
	}

	/// Returns the fixture's shared database pool without creating another pool.
	pub fn database(&self) -> Database {
		self.database.clone()
	}

	/// Returns the private test connection URL when an independent worker pool is required.
	pub fn database_url(&self) -> &str {
		&self.url
	}

	/// Returns this fixture's unique schema name for ownership assertions.
	pub fn name(&self) -> &str {
		&self.name
	}

	/// Closes its pool and removes only the schema created by this fixture.
	pub async fn cleanup(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
		self.database.close().await;
		sqlx::query(&format!("DROP DATABASE `{}`", self.name))
			.execute(&self.admin)
			.await?;
		self.admin.close().await;
		Ok(())
	}
}

/// Runs a case and removes its schema before returning a result or resuming a panic.
///
/// Cases must close runtime sessions and drain owned tasks. Process termination
/// cannot run async cleanup; the outer verification harness checks for leftovers.
pub async fn with_database<F, Fut, Output>(label: &str, test: F) -> Output
where
	F: FnOnce(Database) -> Fut,
	Fut: Future<Output = Output>,
{
	let fixture = TestDatabase::new(label)
		.await
		.expect("local MariaDB fixture must initialize");
	let result = AssertUnwindSafe(async { test(fixture.database()).await })
		.catch_unwind()
		.await;
	fixture
		.cleanup()
		.await
		.expect("disposable MariaDB schema must be removed");
	match result {
		Ok(output) => output,
		Err(panic) => resume_unwind(panic),
	}
}
