//! Cancellable worker loops can back off when their shared database is unavailable.

use std::io::Write;
use std::time::Duration;

use tokio::time::Instant;

/// Recognizes a lost connection or unavailable pool. SQL errors outside the
/// connection class still reach the caller, including invalid schemas and data.
pub(crate) fn connection_unavailable(error: &sqlx::Error) -> bool {
	match error {
		sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
		sqlx::Error::Database(error) => {
			error.code().is_some_and(|code| code.starts_with("08"))
				|| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>().is_some_and(|error| {
					matches!(error.number(), 1040 | 1053 | 1927)
				})
		}
		_ => false,
	}
}

/// Tracks a connection failure across a single continuous worker or scheduler.
#[derive(Default)]
pub(crate) struct ConnectionRetry {
	delay: Duration,
	deadline: Option<Instant>,
}

impl ConnectionRetry {
	/// Schedules a bounded reconnect attempt. Concurrent failures share a deadline.
	pub(crate) fn failed(&mut self, service: &str) -> Instant {
		let now = Instant::now();
		if let Some(deadline) = self.deadline.filter(|deadline| *deadline > now) {
			return deadline;
		}
		if !self.active() {
			let _ = writeln!(
				std::io::stderr().lock(),
				"[{service}] MariaDB connection unavailable. Waiting to reconnect.",
			);
		}
		self.delay = (self.delay * 2).clamp(Duration::from_millis(250), Duration::from_secs(4));
		let deadline = now + self.delay;
		self.deadline = Some(deadline);
		deadline
	}

	/// Reports whether a reconnect is pending or still needs a successful database operation.
	pub(crate) fn active(&self) -> bool {
		self.deadline.is_some()
	}

	/// Returns to normal wakeups after an operation confirms connectivity.
	pub(crate) fn restored(&mut self, service: &str) {
		if self.active() {
			let _ = writeln!(std::io::stderr().lock(), "[{service}] MariaDB connection restored.");
		}
		*self = Self::default();
	}
}
