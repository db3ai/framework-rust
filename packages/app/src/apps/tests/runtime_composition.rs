//! End-to-end installed app contributions and runtime draining through public adapters.

#[path = "../../testing/mod.rs"]
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{
	ActionDefinition, AppDefinition, AppManager, AppManifest, Apps, JobDefinition,
	RouteContract, RouteInput, ScheduleDefinition,
};
use db3_app::cli::{CommandDefinition, CommandOutput};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::http::{Method, Request, Response, Router, StreamingRequest, StreamingResponse};
use db3_app::queue::{JobOutcome, ProcessStatus, Queue, Worker, WorkerOptions};
use db3_app::scheduler::{Scheduler, SchedulerOptions};
use db3_app::{App, AppOptions};
use futures_util::StreamExt;
use serde_json::json;
use tokio::sync::Semaphore;

use support::with_database;

/// App-owned schedule payloads reach app-owned handlers on the existing host and named queue.
#[tokio::test]
async fn installed_contributions_dispatch_and_execute_without_host_registration_lists() {
	with_database("composition", |database| async move {
		let host = Arc::new(App::new(AppOptions::default()).unwrap());
		let counter = host.service(|| AtomicUsize::new(0));
		let mut feature = AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0").unwrap());
		feature.jobs.push(
			JobDefinition::new("refresh", 1).handle(|context| async move {
				let amount = context.delivery.record.data["amount"].as_u64().unwrap() as usize;
				context
					.app
					.service(|| AtomicUsize::new(99))
					.fetch_add(amount, Ordering::SeqCst);
				JobOutcome::Success
			}),
		);
		feature.schedules.push(
			ScheduleDefinition::new("refresh_periodically", "refresh", 1, 10)
				.with_data(json!({"amount": 3}))
				.on_queue("maintenance"),
		);
		let manager = AppManager::new(database.clone(), Apps::new(vec![feature]).unwrap());
		manager.initialize().await.unwrap();
		Queue::initialize(&database).await.unwrap();
		Scheduler::initialize(&database).await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Queue::new(Arc::clone(&runtime)).unwrap();
		let scheduler = Scheduler::new(
			Arc::clone(&runtime),
			Arc::new(queue.clone()),
			runtime.active_apps().schedule_bindings(),
			SchedulerOptions::default(),
		)
		.unwrap();
		assert_eq!(scheduler.tick_at(100).await.unwrap().enqueued, 1);
		let worker = Worker::new(
			queue,
			Arc::clone(&host),
			runtime.active_apps().job_handlers().unwrap(),
			WorkerOptions {
				queues: vec!["maintenance".into()],
				..Default::default()
			},
		)
		.unwrap();
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(counter.load(Ordering::SeqCst), 3);
		runtime.close().await.unwrap();
		manager.uninstall("notes").await.unwrap();
		let history: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM db3_schedule_occurrences WHERE status='enqueued'",
		)
		.fetch_one(database.pool())
		.await
		.unwrap();
		assert_eq!(history, 1);
		host.close().await.unwrap();
	})
	.await;
}

/// HTTP actions, response streams and commands retain admission until their work ends.
#[tokio::test]
async fn closing_runtime_drains_actions_and_commands_before_uninstall() {
	with_database("adapters", |database| async move {
		let entered = Arc::new(Semaphore::new(0));
		let release = Arc::new(Semaphore::new(0));
		let mut feature = AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0").unwrap());
		let action_entered = Arc::clone(&entered);
		let action_release = Arc::clone(&release);
		feature.actions.push(
			ActionDefinition::new(Method::Get, "note", "wait", move |_, _| {
				let entered = Arc::clone(&action_entered);
				let release = Arc::clone(&action_release);
				async move {
					entered.add_permits(1);
					release.acquire().await.unwrap().forget();
					Ok(Response::text(200, "finished"))
				}
			})
			.unwrap(),
		);
		feature.actions.push(ActionDefinition::described_stream(
			RouteContract {
				app_id: "notes".into(), method: Method::Get, path: "/download".into(),
				summary: None, risk: None, status: None, input: RouteInput::default(),
				upload: None, download: true,
			},
			None,
			|_, _| async {
				Ok(StreamingResponse {
					status: 200,
					headers: Default::default(),
					body: Box::pin(futures_util::stream::once(async { Ok(b"finished".to_vec()) })),
				})
			},
		).unwrap());
		let command_entered = Arc::clone(&entered);
		let command_release = Arc::clone(&release);
		feature.commands.push(
			CommandDefinition::new("wait", "Wait for owned work", move |_| {
				let entered = Arc::clone(&command_entered);
				let release = Arc::clone(&command_release);
				async move {
					entered.add_permits(1);
					release.acquire().await.unwrap().forget();
					Ok(CommandOutput::success("finished"))
				}
			})
			.unwrap(),
		);
		let manager = AppManager::new(database, Apps::new(vec![feature]).unwrap());
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		let host = Arc::new(App::new(AppOptions::default()).unwrap());
		let mut router = Router::new();
		runtime
			.mount_routes(&mut router, |_, request, _| async { Ok(request) })
			.unwrap();
		let router = Arc::new(router);
		let mut stream = router.dispatch_stream(
			StreamingRequest {
				metadata: Request { path: "/api/apps/notes/download".into(), ..wait_request() },
				body: Box::pin(futures_util::stream::empty()),
			},
			Arc::clone(&host),
		).await.unwrap();
		let request_router = Arc::clone(&router);
		let request_host = Arc::clone(&host);
		let request =
			tokio::spawn(
				async move { request_router.dispatch(wait_request(), request_host).await },
			);
		let command_runtime = Arc::clone(&runtime);
		let command_host = Arc::clone(&host);
		let command = tokio::spawn(async move {
			command_runtime
				.execute_command("notes:wait", &[], command_host)
				.await
		});
		entered.acquire_many(2).await.unwrap().forget();
		let closing_runtime = Arc::clone(&runtime);
		let mut close = tokio::spawn(async move { closing_runtime.close().await });
		tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				if runtime.enter().is_err() {
					break;
				}
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		assert!(!close.is_finished());
		assert_eq!(
			router
				.dispatch(wait_request(), Arc::clone(&host))
				.await
				.status,
			503
		);
		assert!(runtime
			.execute_command("notes:wait", &[], Arc::clone(&host))
			.await
			.is_err());
		assert!(manager.uninstall("notes").await.is_err());
		release.add_permits(2);
		assert_eq!(request.await.unwrap().status, 200);
		assert_eq!(command.await.unwrap().unwrap().value, "finished");
		assert!(tokio::time::timeout(Duration::from_millis(100), &mut close).await.is_err());
		assert_eq!(stream.body.next().await.unwrap().unwrap(), b"finished");
		drop(stream);
		close.await.unwrap().unwrap();
		manager.uninstall("notes").await.unwrap();
		host.close().await.unwrap();
	})
	.await;
}

/// Builds the declared controller request without depending on an HTTP adapter.
fn wait_request() -> Request {
	Request { remote_address: None,
		method: Method::Get,
		path: "/notes/note/wait".into(),
		query: None,
		headers: Default::default(),
		body: Vec::new(),
	}
}
