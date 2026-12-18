//! MariaDB persistence with database-clock leases and conditional fencing writes.

#[path = "replay.rs"]
mod replay;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::mysql::{MySqlArguments, MySqlDatabaseError, MySqlQueryResult};
use sqlx::{Execute, MySql, QueryBuilder, Row};

use crate::apps::{AppPath, MaintenanceGuard, RegisteredJob, RuntimeSession};
use crate::db::{with_query_monitor_category, Database};

use super::recorded::{NewJobRun, RecordedJobFactory, RunDelivery};
use super::{ClaimedJob, DispatchRequest, JobRecord, JobRunExecution, JobStatus, QueueError, RetryBackoff};

pub(super) const DATABASE_NOW: &str = "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)";
const MAX_DELAY_MS: u64 = 31_536_000_000;
const MAX_DISPATCH_BYTES: usize = 1_048_576;
const ATTEMPT_SCHEMA: &str =
	"ALTER TABLE db3_queue_jobs ADD COLUMN IF NOT EXISTS deferred BOOLEAN NULL";
const RESERVATION_TIME_SCHEMA: &str = "ALTER TABLE db3_queue_jobs
	ADD COLUMN IF NOT EXISTS reserved_at_ms BIGINT UNSIGNED NULL,
	ADD COLUMN IF NOT EXISTS reserved_token CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL";
const RETRY_SCHEMA: &str =
	"ALTER TABLE db3_queue_jobs ADD COLUMN IF NOT EXISTS retry_of CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL";
const RETRY_POLICY_SCHEMA: &str = "ALTER TABLE db3_queue_jobs
	ADD COLUMN IF NOT EXISTS retry_backoff LONGTEXT NULL,
	ADD COLUMN IF NOT EXISTS retry_until_seconds BIGINT UNSIGNED NULL";
const RECORDED_RUN_SCHEMA: &str =
	"ALTER TABLE db3_queue_jobs ADD COLUMN IF NOT EXISTS recorded_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL";
const CHAIN_SCHEMA: &str =
	"ALTER TABLE db3_queue_jobs ADD COLUMN IF NOT EXISTS chained LONGTEXT NULL";
// MariaDB marks binary-collated text columns as BINARY in its protocol. Cast
// projections to text for SQLx without changing exact storage/lookup semantics.
pub(super) const RECORD_COLUMNS: &str = "CAST(id AS CHAR CHARACTER SET utf8mb4) AS id, CAST(owner AS CHAR CHARACTER SET utf8mb4) AS owner, CAST(job AS CHAR CHARACTER SET utf8mb4) AS job, payload_version, payload, CAST(queue AS CHAR CHARACTER SET utf8mb4) AS queue, CAST(status AS CHAR CHARACTER SET utf8mb4) AS status, attempts, max_attempts, fail_on_expired_final_attempt, retry_delay_ms, last_error, CAST(retry_of AS CHAR CHARACTER SET utf8mb4) AS retry_of, retry_backoff, retry_until_seconds, CAST(recorded_run_id AS CHAR CHARACTER SET utf8mb4) AS recorded_run_id, chained";
const DEDUPE_RECORD: &str = "SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id,
	CAST(request_fingerprint AS CHAR CHARACTER SET utf8mb4) AS request_fingerprint,
	fail_on_expired_final_attempt FROM db3_queue_jobs WHERE owner=? AND dedupe_key=? FOR UPDATE";

/// Admission and ordering for one atomic MariaDB claim.
#[derive(Clone, Copy)]
pub(super) enum ClaimQueues<'a> {
	Oldest(&'a [String]),
	Ordered(&'a [String]),
	All {
		exclude: &'a [String],
		after: Option<&'a str>,
	},
}

impl<'a> ClaimQueues<'a> {
	/// Appends the same owner and queue filters to claim and deadline queries.
	fn filter(self, query: &mut QueryBuilder<'a, MySql>, owners: &'a [AppPath]) {
		query.push(" AND owner IN (");
		let mut admitted = query.separated(",");
		for owner in owners {
			admitted.push_bind(owner.as_str());
		}
		admitted.push_unseparated(")");
		let (names, excluded) = match self {
			Self::Oldest(names) | Self::Ordered(names) => (names, false),
			Self::All { exclude, .. } => (exclude, true),
		};
		if !names.is_empty() {
			query.push(if excluded {
				" AND queue NOT IN ("
			} else {
				" AND queue IN ("
			});
			let mut selected = query.separated(",");
			for name in names {
				selected.push_bind(name);
			}
			selected.push_unseparated(")");
		}
	}
}

/// Durable queue bound to one admitted runtime and its installed app catalogue.
///
/// The pool is shared by all concurrent handlers; a claimed job does not retain
/// a connection while the application awaits I/O. Terminal rows retain durable
/// idempotency keys and are not automatically deleted.
#[derive(Clone)]
pub struct Queue {
	runtime: Arc<RuntimeSession>,
	declared: Arc<BTreeMap<String, RegisteredJob>>,
	recorded: Arc<BTreeMap<String, RecordedJobFactory>>,
}

/// A worker's selected delivery outcome after applying the persisted retry policy.
pub(super) struct DeliveryTransition<'a> {
	pub status: &'static str,
	pub delay: Duration,
	pub defer: bool,
	pub reason: Option<&'a str>,
	pub available_at_ms: Option<u64>,
}

impl Queue {
	/// Creates queue metadata only during explicit, quiescent infrastructure setup.
	pub async fn initialize(database: &Database) -> Result<(), QueueError> {
		let mut maintenance = MaintenanceGuard::acquire(database)
			.await
			.map_err(runtime_error)?;
		let result = async {
			maintenance
				.ensure_quiescent()
				.await
				.map_err(runtime_error)?;
			sqlx::query(
				"CREATE TABLE IF NOT EXISTS db3_queue_jobs (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			owner VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			job VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			payload_version INT UNSIGNED NOT NULL,
			payload LONGTEXT NOT NULL,
			queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			attempts INT UNSIGNED NOT NULL DEFAULT 0,
			max_attempts INT UNSIGNED NOT NULL,
			fail_on_expired_final_attempt BOOLEAN NULL,
			retry_delay_ms BIGINT UNSIGNED NOT NULL,
			available_at_ms BIGINT UNSIGNED NOT NULL,
			lease_until_ms BIGINT UNSIGNED NULL,
			lease_token CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			dedupe_key VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NULL,
			request_fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			last_error TEXT NULL,
			created_at_ms BIGINT UNSIGNED NOT NULL,
			updated_at_ms BIGINT UNSIGNED NOT NULL,
			UNIQUE KEY uq_queue_dedupe (owner, dedupe_key),
			UNIQUE KEY uq_queue_token (lease_token),
			KEY ix_queue_ready (queue, status, available_at_ms),
			KEY ix_queue_expiry (status, lease_until_ms),
			KEY ix_queue_owner (owner, status)
		) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			)
			.execute(maintenance.connection())
			.await?;
			// Keeping existing rows NULL preserves their original expiry policy and receipt.
			sqlx::query("ALTER TABLE db3_queue_jobs ADD COLUMN IF NOT EXISTS fail_on_expired_final_attempt BOOLEAN NULL")
				.execute(maintenance.connection())
				.await?;
			sqlx::query(ATTEMPT_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(RESERVATION_TIME_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(RETRY_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(RETRY_POLICY_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(RECORDED_RUN_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(CHAIN_SCHEMA).execute(maintenance.connection()).await?;
			sqlx::query(super::receipts::RECEIPT_SCHEMA).execute(maintenance.connection()).await?;
			super::presence::initialize(maintenance.connection()).await?;
			Ok::<(), QueueError>(())
		}
		.await;
		let cleanup = maintenance.close().await.map_err(runtime_error);
		result?;
		cleanup
	}

	/// Applies the additive attempt marker to an existing queue during an explicit release.
	/// Prior binaries can still read and settle their jobs with their existing columns.
	pub async fn expand_attempt_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(ATTEMPT_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Adds a lease-specific claim timestamp for operator monitoring across rolling releases.
	pub async fn expand_reservation_time_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(RESERVATION_TIME_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Adds nullable replay lineage during an explicit compatible schema release.
	/// Existing jobs and prior binary projections continue to use the same columns.
	pub async fn expand_retry_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(RETRY_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Adds adaptive retry metadata without rewriting existing queued deliveries.
	pub async fn expand_retry_policy_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(RETRY_POLICY_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Adds the optional run reference to existing queue deliveries without rewriting them.
	pub async fn expand_recorded_run_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(RECORDED_RUN_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Adds space for ordered successors while preserving existing queue jobs.
	pub async fn expand_chain_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(CHAIN_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Extends existing worker observations with exclusions and cumulative outcomes.
	/// Older workers can continue writing observations during a rolling release.
	pub async fn expand_worker_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(super::presence::EXPAND_SCHEMA).execute(database.executor()).await?;
		Ok(())
	}

	/// Binds queue operations to the exact installed job declarations of a runtime.
	pub fn new(runtime: Arc<RuntimeSession>) -> Result<Self, QueueError> {
		let _permit = runtime.enter().map_err(runtime_error)?;
		let active = runtime.active_apps();
		let declared = active.jobs()
			.into_iter()
			.map(|job| (job.name.clone(), job))
			.collect();
		let recorded = Arc::new(active.recorded_jobs());
		Ok(Self {
			runtime,
			declared: Arc::new(declared),
			recorded,
		})
	}

	/// Returns the shared runtime for lifecycle-aware scheduler and host composition.
	pub fn runtime(&self) -> &Arc<RuntimeSession> {
		&self.runtime
	}

	/// Returns the existing application pool without opening another per-job pool.
	pub fn database(&self) -> &Database {
		self.runtime.database()
	}

	/// Signals committed queue work after the owning transaction commits.
	/// Use this after a successful outer commit when enqueuing through a transaction or savepoint.
	pub async fn notify_committed(&self) {
		self.runtime.queue_wakeups().committed().await;
	}

	/// Locks the actual delivery before checking expiry under the database clock.
	/// The domain transaction must use the database that owns the delivery.
	pub(crate) async fn guard_transaction_lease(
		tx: &mut sqlx::Transaction<'_, MySql>,
		delivery: &ClaimedJob,
	) -> Result<bool, QueueError> {
		let row = sqlx::query("SELECT id FROM db3_queue_jobs WHERE id=? FOR UPDATE")
			.bind(&delivery.record.id)
			.fetch_optional(&mut **tx)
			.await?;
		if row.is_none() {
			return Ok(false);
		}
		let current = sqlx::query(&format!(
			"SELECT id FROM db3_queue_jobs WHERE id=? AND status='running'
			 AND lease_token=? AND lease_until_ms>{DATABASE_NOW} FOR UPDATE"
		))
		.bind(&delivery.record.id)
		.bind(&delivery.lease_token)
		.fetch_optional(&mut **tx)
		.await?;
		Ok(current.is_some())
	}

	/// Validates a request against immutable installed declarations without side effects.
	pub fn validate_dispatch(&self, request: &DispatchRequest) -> Result<(), QueueError> {
		let declaration = self
			.declared
			.get(&request.job)
			.ok_or_else(|| QueueError::Definition("job is not declared by an active app".into()))?;
		if declaration.owner != request.owner
			|| declaration.payload_version != request.payload_version
		{
			return Err(QueueError::Definition(
				"job owner or payload version is incompatible".into(),
			));
		}
		if request.owner.as_str().len() > 191
			|| request.job.len() > 191
			|| !(1..=1_000_000).contains(&request.max_attempts)
		{
			return Err(QueueError::Definition(
				"job identity or retry budget is out of bounds".into(),
			));
		}
		validate_queue_name(&request.queue)?;
		duration_ms(request.delay)?;
		duration_ms(request.retry_delay)?;
		if request.idempotency_key.as_ref().is_some_and(|key| {
			key.is_empty() || key.len() > 191 || !key.bytes().all(|byte| byte.is_ascii_graphic())
		}) {
			return Err(QueueError::Definition(
				"idempotency key must be 1..191 visible ASCII bytes".into(),
			));
		}
		if request.data.to_string().len() > MAX_DISPATCH_BYTES {
			return Err(QueueError::Definition("job payload exceeds one MiB".into()));
		}
		for step in &request.chained {
			if !self.declared.get(&step.job).is_some_and(|job| {
				job.owner.as_str() == step.owner && job.payload_version == step.payload_version
			}) {
				return Err(QueueError::Definition("chain step owner or payload version is incompatible".into()));
			}
		}
		Ok(())
	}

	/// Durably accepts a validated job, returning the original id for an identical dedupe key.
	///
	/// No handler runs here. Unique owner/key identity survives completion and
	/// failure. Reusing a key with different data or policy is rejected.
	pub async fn dispatch(&self, mut request: DispatchRequest) -> Result<String, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		self.validate_dispatch(&request)?;
		if let Some(run) = self.prepare_named_run(&request.job, &request.data)? {
			if request.idempotency_key.is_none() {
				let tenant = run.tenant_id.clone();
				let id = self.create_job_run(run).await?;
				return self.enqueue_job_run(&tenant, &id, request).await;
			}
			let mut transaction = self.database().pool().begin().await?;
			let id = self.insert_named_run(&mut transaction, request, run).await?;
			transaction.commit().await?;
			self.notify_committed().await;
			return Ok(id);
		}
		let accepted = Acceptance::prepare(&mut request, None)?;
		execute_atomic(self.database(), accepted.insert(&request)).await?;
		let accepted = if let Some(key) = request.idempotency_key {
			let row = sqlx::query(DEDUPE_RECORD)
				.bind(request.owner.as_str())
				.bind(key)
				.fetch_one(self.database().executor())
				.await?;
			accepted_job(&row, &accepted.fingerprint, request.fail_on_expired_final_attempt)?
		} else {
			accepted.id
		};
		self.notify_committed().await;
		Ok(accepted)
	}

	/// Prepares a saved run from an installed job's ordinary producer payload.
	pub(super) fn prepare_named_run(&self, job: &str, data: &Value) -> Result<Option<NewJobRun>, QueueError> {
		self.recorded.get(job).map(|factory| {
			let mut run = factory(data)?;
			run.job_type = job.to_owned();
			Ok(run)
		}).transpose()
	}

	/// Stores a named acceptance and its run together, deduplicating against the original request.
	pub(super) async fn insert_named_run(
		&self,
		transaction: &mut sqlx::Transaction<'_, MySql>,
		request: DispatchRequest,
		run: NewJobRun,
	) -> Result<String, QueueError> {
		let reference = RunDelivery {
			run_id: ulid::Ulid::new().to_string(),
			delivery_key: ulid::Ulid::new().to_string(),
		};
		let id = Self::insert_in_transaction(transaction, request, Some(&reference)).await?;
		if id == reference.delivery_key {
			self.insert_job_run(transaction, run, &reference.run_id, Some(&reference.delivery_key)).await?;
		} else {
			let tenant: Option<String> = sqlx::query_scalar("SELECT r.tenant_id FROM db3_queue_jobs j LEFT JOIN job_runs r ON r.id=j.recorded_run_id WHERE j.id=? FOR UPDATE")
				.bind(&id).fetch_one(&mut **transaction).await?;
			if tenant.is_some_and(|tenant| tenant != run.tenant_id) {
				return Err(QueueError::IdempotencyConflict);
			}
		}
		Ok(id)
	}

	/// Enqueues atomically inside the caller's transaction without borrowing a second pool connection.
	///
	/// The transaction must use this queue's selected database. Its owner retains
	/// the enclosing runtime operation until commit/rollback and exposes the receipt
	/// only after commit. Database errors and cancellation require rolling back
	/// the complete domain transaction. A rejected named run rolls back to its savepoint.
	/// No external side effects occur here, and uncommitted jobs remain unclaimable.
	pub async fn dispatch_in_transaction(
		&self,
		transaction: &mut sqlx::Transaction<'_, MySql>,
		request: DispatchRequest,
	) -> Result<String, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		self.validate_dispatch(&request)?;
		let expected = self
			.database()
			.pool()
			.connect_options()
			.get_database()
			.map(str::to_owned)
			.ok_or_else(|| {
				QueueError::Definition("queue database must be explicitly selected".into())
			})?;
		let actual: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
			.fetch_one(&mut **transaction)
			.await?;
		if actual.as_deref() != Some(expected.as_str()) {
			return Err(QueueError::Definition(
				"queue transaction belongs to another database".into(),
			));
		}
		if let Some(run) = self.prepare_named_run(&request.job, &request.data)? {
			let point = format!("db3_recorded_{}", ulid::Ulid::new());
			sqlx::query(&format!("SAVEPOINT {point}")).persistent(false)
				.execute(&mut **transaction).await?;
			let accepted = self.insert_named_run(transaction, request, run).await;
			if matches!(&accepted, Err(QueueError::Database(_))) {
				// MariaDB may have discarded the savepoint. The caller rolls back the enclosing transaction.
				return accepted;
			}
			if accepted.is_err() {
				sqlx::query(&format!("ROLLBACK TO SAVEPOINT {point}")).persistent(false)
					.execute(&mut **transaction).await?;
			}
			sqlx::query(&format!("RELEASE SAVEPOINT {point}")).persistent(false)
				.execute(&mut **transaction).await?;
			return accepted;
		}
		Self::insert_in_transaction(transaction, request, None).await
	}

	/// Inserts a validated request on the selected database and checks a reused acceptance key.
	pub(super) async fn insert_in_transaction(
		transaction: &mut sqlx::Transaction<'_, MySql>,
		mut request: DispatchRequest,
		binding: Option<&super::recorded::RunDelivery>,
	) -> Result<String, QueueError> {
		let accepted = Acceptance::prepare(&mut request, binding)?;
		accepted.insert(&request).execute(&mut **transaction).await?;
		if let Some(key) = request.idempotency_key {
			let row = sqlx::query(DEDUPE_RECORD)
				.bind(request.owner.as_str())
				.bind(key)
				.fetch_one(&mut **transaction)
				.await?;
			return accepted_job(&row, &accepted.fingerprint, request.fail_on_expired_final_attempt);
		}
		Ok(accepted.id)
	}

	/// Enqueues on the exact live ActiveRecord transaction/savepoint without acquiring another connection.
	///
	/// The caller retains its runtime operation until the owning transaction commits or rolls back.
	/// Nested savepoints, closed scopes and another selected database obey the same ownership
	/// checks as field-aware writes. Acceptance remains invisible until the outer commit, and
	/// dispatch validation, durable deduplication and conflict handling match ordinary enqueue.
	pub async fn dispatch_in_scope(
		&self,
		scope: &crate::db::TransactionScope,
		request: DispatchRequest,
	) -> Result<String, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		let mut state = scope.lock().await.map_err(|error| match error {
			crate::db::DbError::Sql(error) => QueueError::Database(error),
			_ => QueueError::Definition("queue transaction scope is unavailable".into()),
		})?;
		let transaction = state
			.transaction
			.as_mut()
			.ok_or_else(|| QueueError::Definition("queue transaction scope is closed".into()))?;
		self.dispatch_in_transaction(transaction, request).await
	}

	/// Atomically claims one available delivery in the selected named queues.
	///
	/// The reservation locks one eligible row and skips other held rows. Expired
	/// attempts receive a new token before the claim commits.
	pub async fn claim(
		&self,
		queues: &[String],
		lease: Duration,
	) -> Result<Option<ClaimedJob>, QueueError> {
		self.claim_selected(ClaimQueues::Oldest(queues), lease)
			.await
	}

	/// Claims directly against the selected lanes without a separate discovery read.
	pub(super) async fn claim_selected(
		&self,
		queues: ClaimQueues<'_>,
		lease: Duration,
	) -> Result<Option<ClaimedJob>, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		let names = match queues {
			ClaimQueues::Oldest(names) | ClaimQueues::Ordered(names) => names,
			ClaimQueues::All { exclude, .. } => exclude,
		};
		let wildcard = matches!(queues, ClaimQueues::All { .. });
		if (!wildcard && names.is_empty()) || lease.is_zero() {
			return Err(QueueError::Definition(
				"claims require queues and a positive lease".into(),
			));
		}
		for queue in names {
			validate_queue_name(queue)?;
		}
		let lease = duration_ms(lease)?;
		let owners = self.active_queue_owners();
		if owners.is_empty() {
			return Ok(None);
		}
		let token = ulid::Ulid::new().to_string();
		let mut query = QueryBuilder::<MySql>::new(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) FROM db3_queue_jobs
			 WHERE ((status='pending' AND available_at_ms<=",
		);
		query
			.push(DATABASE_NOW)
			.push(") OR (status='running' AND lease_until_ms<=")
			.push(DATABASE_NOW)
			.push("))");
		queues.filter(&mut query, &owners);
		query.push(" ORDER BY ");
		match queues {
			ClaimQueues::Oldest(_) => {}
			ClaimQueues::Ordered(names) => {
				query.push("FIELD(queue,");
				let mut order = query.separated(",");
				for name in names {
					order.push_bind(name);
				}
				order.push_unseparated("),");
			}
			ClaimQueues::All { after, .. } => {
				if let Some(after) = after {
					query.push("(queue<=").push_bind(after).push("),");
				}
				query.push("queue,");
			}
		}
		query.push("available_at_ms,id LIMIT 1 FOR UPDATE SKIP LOCKED");
		let mut selection = query.build();
		let statement = selection.sql().to_owned();
		let arguments = selection.take_arguments().map_err(sqlx::Error::Encode)?.unwrap_or_default();
		let reserve = format!(
			"UPDATE db3_queue_jobs SET status='running',lease_token=?,lease_until_ms={DATABASE_NOW}+?,
			attempts=attempts+1,updated_at_ms={DATABASE_NOW},reserved_at_ms={DATABASE_NOW},reserved_token=? WHERE id=?"
		);
		let read_claim = format!(
			"SELECT {RECORD_COLUMNS}, EXISTS(SELECT 1 FROM db3_queue_receipts r WHERE r.job_id=db3_queue_jobs.id) AS retain_receipt
			FROM db3_queue_jobs WHERE id=?"
		);
		let row = retry_rolled_back(|| with_query_monitor_category("queue", async {
			// Keep selection and reservation atomic so another pool cannot claim the selected row.
			let mut transaction = self.database().pool().begin().await?;
			let id = sqlx::query_scalar_with::<MySql, String, _>(&statement, arguments.clone())
				.fetch_optional(&mut *transaction).await?;
			let row = if let Some(id) = id {
				sqlx::query(&reserve).bind(&token).bind(lease).bind(&token).bind(&id)
					.execute(&mut *transaction).await?;
				Some(sqlx::query(&read_claim).bind(id).fetch_one(&mut *transaction).await?)
			} else {
				None
			};
			transaction.commit().await?;
			Ok(row)
		})).await?;
		row.map(|row| {
			let record = record(&row)?;
			Ok(ClaimedJob {
				retry_delay: Duration::from_millis(row.try_get("retry_delay_ms")?),
				has_successors: !record.chained.is_empty(),
				retain_receipt: row.try_get("retain_receipt")?,
				record,
				lease_token: token,
				retry_plan: Arc::new(tokio::sync::OnceCell::new()),
			})
		})
		.transpose()
	}

	/// Measures the next available delivery or lease expiry from the database clock.
	pub(super) async fn next_attempt_delay(
		&self,
		queues: ClaimQueues<'_>,
	) -> Result<Option<Duration>, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		let owners = self.active_queue_owners();
		if owners.is_empty() {
			return Ok(None);
		}
		let mut query = QueryBuilder::<MySql>::new(
			"SELECT CAST(GREATEST(0,CAST(MIN(CASE WHEN status='pending' THEN available_at_ms ELSE lease_until_ms END) AS SIGNED)-CAST(",
		);
		query.push(DATABASE_NOW).push(
			" AS SIGNED)) AS UNSIGNED) FROM db3_queue_jobs WHERE status IN ('pending','running')",
		);
		queues.filter(&mut query, &owners);
		let millis: Option<u64> = query
			.build_query_scalar()
			.fetch_one(self.database().executor())
			.await?;
		Ok(millis.map(Duration::from_millis))
	}

	/// Discovers queue names with pending or leased work from the admitted applications.
	pub async fn queue_names(&self) -> Result<Vec<String>, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		let owners = self.active_queue_owners();
		if owners.is_empty() {
			return Ok(Vec::new());
		}
		let mut query = QueryBuilder::<MySql>::new(
			"SELECT DISTINCT CAST(queue AS CHAR CHARACTER SET utf8mb4) AS name
			 FROM db3_queue_jobs WHERE status IN ('pending','running') AND owner IN (",
		);
		let mut selected = query.separated(",");
		for owner in &owners {
			selected.push_bind(owner.as_str());
		}
		selected.push_unseparated(") ORDER BY name");
		Ok(query
			.build_query_scalar()
			.fetch_all(self.database().executor())
			.await?)
	}

	/// Uses the same immutable application admission for discovery and leasing.
	fn active_queue_owners(&self) -> Vec<AppPath> {
		self.runtime
			.active_apps()
			.describe()
			.into_iter()
			.map(|app| app.path)
			.collect()
	}

	/// Renews only an unexpired lease still owned by this exact attempt.
	pub async fn renew(&self, delivery: &ClaimedJob, lease: Duration) -> Result<bool, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		self.renew_owned(delivery, lease).await
	}

	/// Renews a delivery while an existing worker permit keeps the runtime admitted.
	pub(crate) async fn renew_owned(
		&self,
		delivery: &ClaimedJob,
		lease: Duration,
	) -> Result<bool, QueueError> {
		let lease = duration_ms(lease)?;
		if lease == 0 {
			return Err(QueueError::Definition("lease must be positive".into()));
		}
		let statement = format!(
			"UPDATE db3_queue_jobs SET lease_until_ms=GREATEST(lease_until_ms+1,{DATABASE_NOW}+?),updated_at_ms={DATABASE_NOW}
			WHERE id=? AND status='running' AND lease_token=? AND lease_until_ms>{DATABASE_NOW}"
		);
		Ok(execute_atomic(
			self.database(),
			sqlx::query(&statement)
				.bind(lease)
				.bind(&delivery.record.id)
				.bind(&delivery.lease_token),
		)
		.await?
		.rows_affected()
			== 1)
	}

	/// Marks success only while this exact unexpired lease still owns the delivery.
	pub async fn complete(&self, delivery: &ClaimedJob) -> Result<bool, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		ordinary_settlement(delivery)?;
		self.transition_owned(delivery, "succeeded", Duration::ZERO, false, None, None)
			.await
	}

	/// Marks permanent failure only while this exact unexpired lease still owns the delivery.
	pub async fn fail(&self, delivery: &ClaimedJob, reason: &str) -> Result<bool, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		ordinary_settlement(delivery)?;
		self.transition_owned(delivery, "failed", Duration::ZERO, false, Some(reason), None)
			.await
	}

	/// Requeues an owned delivery, optionally restoring the attempt consumed by a deferral.
	pub async fn release(
		&self,
		delivery: &ClaimedJob,
		delay: Duration,
		defer: bool,
		reason: &str,
	) -> Result<bool, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		ordinary_settlement(delivery)?;
		self.transition_owned(delivery, "pending", delay, defer, Some(reason), None)
			.await
	}

	/// Applies one fenced terminal/retry transition under the worker's existing permit.
	pub(crate) async fn transition_owned(
		&self,
		delivery: &ClaimedJob,
		status: &'static str,
		delay: Duration,
		defer: bool,
		reason: Option<&str>,
		available_at_ms: Option<u64>,
	) -> Result<bool, QueueError> {
		let update = delivery_update(delivery, DeliveryTransition {
			status, delay, defer, reason, available_at_ms,
		})?;
		let chained = status == "succeeded" && delivery.has_successors;
		let retained = status != "pending" && delivery.retain_receipt;
		if chained || retained {
			let mut transaction = self.database().pool().begin().await?;
			let changed = update.execute(&mut *transaction).await?.rows_affected() == 1;
			if changed && chained {
				self.advance_chain(&mut transaction, &delivery.record.id).await?;
			}
			if changed && retained {
				super::receipts::settle_receipt(&mut transaction, &delivery.record.id).await?;
			}
			transaction.commit().await?;
			if changed && chained {
				self.notify_committed().await;
			}
			return Ok(changed);
		}
		let changed = execute_atomic(self.database(), update).await?.rows_affected() == 1;
		if changed && status == "pending" {
			self.notify_committed().await;
		}
		Ok(changed)
	}

	/// Commits the retained outcome and the fenced delivery in one transaction.
	/// A committed application stop acknowledges the delivery without scheduling a retry.
	pub(super) async fn transition_recorded(
		&self,
		delivery: &ClaimedJob,
		run: &JobRunExecution,
		mut transition: DeliveryTransition<'_>,
	) -> Result<Option<bool>, QueueError> {
		// If the lease expires or a projection fails, leave both records available to recovery.
		let mut transaction = self.database().pool().begin().await?;
		let stopped = match run.settle_in(&mut transaction, transition.status, transition.reason).await {
			Err(QueueError::JobRunLeaseLost) => return Ok(None),
			result => result?,
		};
		transition.reason = None;
		if stopped {
			transition = DeliveryTransition {
				status: "succeeded", delay: Duration::ZERO, defer: false, reason: None, available_at_ms: None,
			};
		}
		let pending = transition.status == "pending";
		let chained = !stopped && transition.status == "succeeded" && delivery.has_successors;
		let changed = delivery_update(delivery, transition)?.execute(&mut *transaction).await?.rows_affected() == 1;
		if !changed {
			return Ok(None);
		}
		if chained {
			self.advance_chain(&mut transaction, &delivery.record.id).await?;
		}
		if !pending && delivery.retain_receipt {
			super::receipts::settle_receipt(&mut transaction, &delivery.record.id).await?;
		}
		transaction.commit().await?;
		if pending || chained {
			self.notify_committed().await;
		}
		Ok(Some(stopped))
	}

	/// Returns a detached delivery only when its owner belongs to this installed runtime.
	pub async fn inspect(&self, id: &str) -> Result<Option<JobRecord>, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		let Some(row) = sqlx::query(&format!(
			"SELECT {RECORD_COLUMNS} FROM db3_queue_jobs WHERE id=?"
		))
		.bind(id)
		.fetch_optional(self.database().executor())
		.await?
		else {
			return Ok(None);
		};
		let value = record(&row)?;
		if !self
			.runtime
			.active_apps()
			.describe()
			.iter()
			.any(|app| app.path == value.owner)
		{
			return Ok(None);
		}
		Ok(Some(value))
	}

	/// Returns the immutable set of job identities accepted by this runtime.
	pub(crate) fn declarations(&self) -> &BTreeMap<String, RegisteredJob> {
		&self.declared
	}
}

/// Prevents standalone delivery operations from stranding a recorded run.
fn ordinary_settlement(delivery: &ClaimedJob) -> Result<(), QueueError> {
	if delivery.record.run_id.is_some() {
		return Err(QueueError::Definition("a recorded delivery must be settled through its worker".into()));
	}
	Ok(())
}

/// Builds the same conditional delivery write for standalone and recorded settlement.
fn delivery_update<'a>(
	delivery: &'a ClaimedJob, outcome: DeliveryTransition<'_>,
) -> Result<sqlx::query::Query<'a, MySql, MySqlArguments>, QueueError> {
	static UPDATE: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!(
		"UPDATE db3_queue_jobs SET status=?,available_at_ms=COALESCE(?,{DATABASE_NOW}+?),
		attempts=attempts-?,lease_token=NULL,lease_until_ms=NULL,reserved_at_ms=NULL,reserved_token=NULL,
		last_error=?,deferred=?,updated_at_ms={DATABASE_NOW}
		WHERE id=? AND status='running' AND lease_token=? AND lease_until_ms>{DATABASE_NOW}"
	));
	let delay = duration_ms(outcome.delay)?;
	let reason = outcome.reason.map(|value| value.chars().take(2048).collect::<String>());
	Ok(sqlx::query(&UPDATE).bind(outcome.status).bind(outcome.available_at_ms).bind(delay)
		.bind(u32::from(outcome.defer)).bind(reason).bind(outcome.defer)
		.bind(&delivery.record.id).bind(&delivery.lease_token))
}

/// Executes one autocommit mutation with a bounded retry after a confirmed rollback.
async fn execute_atomic(
	database: &Database,
	mut query: sqlx::query::Query<'_, MySql, MySqlArguments>,
) -> Result<MySqlQueryResult, sqlx::Error> {
	let statement = query.sql().to_owned();
	let arguments = query
		.take_arguments()
		.map_err(sqlx::Error::Encode)?
		.unwrap_or_default();
	retry_rolled_back(|| with_query_monitor_category(
		"queue",
		sqlx::query_with::<MySql, _>(&statement, arguments.clone()).execute(database.executor()),
	)).await
}

/// Replays the whole claim transaction or autocommit write only after a server-confirmed deadlock rollback.
async fn retry_rolled_back<T, F, Fut>(mut operation: F) -> Result<T, sqlx::Error>
where
	F: FnMut() -> Fut,
	Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
{
	let mut retries = 0;
	loop {
		match operation().await {
			Err(error)
				if retries < 4
					&& error
						.as_database_error()
						.and_then(|error| error.try_downcast_ref::<MySqlDatabaseError>())
						.is_some_and(|error| error.number() == 1213) =>
			{
				let jitter = u128::from(ulid::Ulid::new()) as u64 & 3;
				tokio::time::sleep(Duration::from_millis((1 << retries) + jitter)).await;
				retries += 1;
			}
			result => return result,
		}
	}
}

/// Resolves SQL bindings and a stable identity for either dispatch transaction owner.
struct Acceptance {
	id: String,
	run_id: Option<String>,
	payload: String,
	chained: Option<String>,
	fingerprint: String,
	delay: u64,
	retry: u64,
	window: Option<u64>,
	backoff: Option<String>,
}

impl Acceptance {
	/// Preserves the exact fingerprint of legacy options and adds resolved policy only when supplied.
	fn prepare(request: &mut DispatchRequest, binding: Option<&RunDelivery>) -> Result<Self, QueueError> {
		let window = request.resolve_retry_policy()?;
		let retry = duration_ms(request.retry_delay)?;
		let delay = duration_ms(request.delay)?;
		let mut identity = json!({
			"format":1,"owner":request.owner.as_str(),"job":request.job,
			"payload_version":request.payload_version,"data":request.data,
			"queue":request.queue,"max_attempts":request.max_attempts,
			"retry_delay_ms":retry,"delay_ms":delay
		});
		let backoff = request.backoff.map(|policy| {
			let mut value = json!(policy);
			value.sort_all_objects();
			let encoded = value.to_string();
			identity["retry_backoff"] = value;
			encoded
		});
		if let Some(window) = window {
			identity["retry_window_seconds"] = json!(window);
		}
		let chained = if request.chained.is_empty() {
			None
		} else {
			let mut chain = json!(&request.chained);
			chain.sort_all_objects();
			identity["chained"] = chain;
			Some(identity["chained"].to_string())
		};
		identity.sort_all_objects();
		let fingerprint = format!("{:x}", Sha256::digest(identity.to_string().as_bytes()));
		let payload = match binding {
			Some(reference) => serde_json::to_string(reference).map_err(|error| QueueError::Definition(error.to_string()))?,
			None => identity["data"].to_string(),
		};
		if chained.as_ref().is_some_and(|chain| chain.len() + payload.len() > MAX_DISPATCH_BYTES) {
			return Err(QueueError::Definition("queue chain payload exceeds one MiB".into()));
		}
		let (id, run_id) = binding
			.map(|reference| (reference.delivery_key.clone(), Some(reference.run_id.clone())))
			.unwrap_or_else(|| (ulid::Ulid::new().to_string(), None));
		Ok(Self { id, run_id, payload, chained, fingerprint, delay, retry, window, backoff })
	}

	/// Computes availability and the retry deadline from the same acceptance statement.
	fn insert<'q>(&'q self, request: &'q DispatchRequest) -> sqlx::query::Query<'q, MySql, MySqlArguments> {
		static INSERT: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| format!(
			"INSERT INTO db3_queue_jobs
			(id,owner,job,payload_version,payload,queue,status,max_attempts,fail_on_expired_final_attempt,retry_delay_ms,
			retry_backoff,retry_until_seconds,available_at_ms,dedupe_key,request_fingerprint,created_at_ms,updated_at_ms,recorded_run_id,chained)
			VALUES (?,?,?,?,?,?,'pending',?,?,?,?,CAST(UNIX_TIMESTAMP() AS UNSIGNED)+?,{DATABASE_NOW}+?,?,?,{DATABASE_NOW},{DATABASE_NOW},?,?)
			ON DUPLICATE KEY UPDATE id=id"
		));
		sqlx::query(&INSERT)
			.bind(&self.id)
			.bind(request.owner.as_str())
			.bind(&request.job)
			.bind(request.payload_version)
			.bind(&self.payload)
			.bind(&request.queue)
			.bind(request.max_attempts)
			.bind(request.fail_on_expired_final_attempt)
			.bind(self.retry)
			.bind(&self.backoff)
			.bind(self.window)
			.bind(self.delay)
			.bind(&request.idempotency_key)
			.bind(&self.fingerprint)
			.bind(&self.run_id)
			.bind(&self.chained)
	}
}

/// Confirms that a repeated request still describes the accepted delivery.
fn accepted_job(
	row: &sqlx::mysql::MySqlRow,
	fingerprint: &str,
	fail_on_expiry: bool,
) -> Result<String, QueueError> {
	let policy: Option<bool> = row.try_get("fail_on_expired_final_attempt")?;
	if row.try_get::<String, _>("request_fingerprint")? != fingerprint
		|| policy.is_some_and(|stored| stored != fail_on_expiry)
	{
		return Err(QueueError::IdempotencyConflict);
	}
	Ok(row.try_get("id")?)
}

/// Converts runtime admission failures at the queue boundary without changing lifecycle ownership.
pub(super) fn runtime_error(error: impl std::fmt::Display) -> QueueError {
	QueueError::Runtime(error.to_string())
}

/// Restricts named queues to portable, bounded, nonempty ASCII identifiers.
pub(crate) fn validate_queue_name(name: &str) -> Result<(), QueueError> {
	if name.is_empty()
		|| name.len() > 64
		|| !name
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
	{
		return Err(QueueError::Definition("invalid named queue".into()));
	}
	Ok(())
}

/// Converts bounded millisecond precision without silently overflowing database arithmetic.
pub(crate) fn duration_ms(value: Duration) -> Result<u64, QueueError> {
	let milliseconds = u64::try_from(value.as_millis())
		.map_err(|_| QueueError::Definition("duration is out of bounds".into()))?;
	if milliseconds > MAX_DELAY_MS || (!value.is_zero() && milliseconds == 0) {
		return Err(QueueError::Definition(
			"duration must be millisecond precision and at most one year".into(),
		));
	}
	Ok(milliseconds)
}

/// Decodes a durable row without executing or deserializing executable application types.
pub(super) fn record(row: &sqlx::mysql::MySqlRow) -> Result<JobRecord, QueueError> {
	let backoff = row.try_get::<Option<String>, _>("retry_backoff")?.map(|encoded| {
		serde_json::from_str::<RetryBackoff>(&encoded).ok()
			.filter(|policy| policy.valid() && policy.max_seconds >= policy.initial_seconds)
			.ok_or_else(|| QueueError::Corrupt("invalid queue retry backoff".into()))
	}).transpose()?;
	Ok(JobRecord {
		id: row.try_get("id")?,
		owner: AppPath::new(row.try_get::<String, _>("owner")?)
			.map_err(|_| QueueError::Corrupt("invalid app owner".into()))?,
		job: row.try_get("job")?,
		payload_version: row.try_get("payload_version")?,
		data: serde_json::from_str(&row.try_get::<String, _>("payload")?)
			.map_err(|_| QueueError::Corrupt("invalid JSON payload".into()))?,
		queue: row.try_get("queue")?,
		status: JobStatus::parse(&row.try_get::<String, _>("status")?)?,
		attempts: row.try_get("attempts")?,
		max_attempts: row.try_get("max_attempts")?,
		backoff,
		retry_until: row.try_get("retry_until_seconds")?,
		fail_on_expired_final_attempt: row
			.try_get::<Option<bool>, _>("fail_on_expired_final_attempt")?
			.unwrap_or(true),
		retry_of: row.try_get("retry_of")?,
		last_error: row.try_get("last_error")?,
		run_id: row.try_get("recorded_run_id")?,
		chained: row.try_get::<Option<String>, _>("chained")?
			.map(|body| serde_json::from_str(&body).map_err(|_| QueueError::Corrupt("invalid queue chain".into())))
			.transpose()?.unwrap_or_default(),
	})
}
