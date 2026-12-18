//! Durable application jobs, fenced MariaDB deliveries and bounded async workers.

mod batch;
mod cancel;
mod cancellation;
mod chain;
mod commands;
mod contracts;
mod failures;
mod job_run_schema;
mod presence;
mod prune_job_runs;
mod recorded;
#[cfg(feature = "redis-queue")]
pub mod redis_backend;
mod retry_policy;
mod scaffold;
mod receipts;
mod store;
mod wakeup;
mod worker;
mod worker_command;
mod worker_slots;

pub use batch::BatchDispatchError;
pub(crate) use cancel::cancel_waiting_delivery;
pub use cancellation::Cancellation;
pub use chain::ChainStep;
pub use commands::create_queue_commands;
pub use contracts::{
	ClaimedJob, DispatchRequest, HandlerRegistry, JobContext, JobOutcome, JobRecord, JobStatus,
	QueueError, RetryOptions,
};
pub(crate) use contracts::{JobHandler, RegisteredJobHandler};
pub use failures::{FailedJob, FailureSummary};
pub use presence::{WorkerJobReference, WorkerRecord};
pub use prune_job_runs::{initialize_job_run_history, prune_job_runs, JobRunRetention};
pub use recorded::{current_job_run, JobRun, JobRunAttempt, JobRunEvent, JobRunExecution, JobRunProgress, NewJobRun};
pub(crate) use recorded::RecordedJobFactory;
pub use retry_policy::{BackoffStrategy, RetryBackoff};
pub use scaffold::{create_job, job_template, make_job_command, CreateJobOptions, CreatedJob};
pub use store::Queue;
pub use wakeup::QueueWakeups;
pub use worker::{BlockingLane, ProcessResult, ProcessStatus, Worker, WorkerOptions, WorkerReport};
pub use worker_command::{create_queue_worker_command, WorkerCommand, WorkerPool};
