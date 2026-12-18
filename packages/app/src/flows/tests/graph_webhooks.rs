//! Shared HTTP and queue checks for v2 webhook deliveries.

use std::collections::BTreeMap;
use std::sync::Arc;

use db3_app::apps::AppPath;
use db3_app::flows::graph::{
	flow_webhook_routes, DurableGraph, GraphDefinition, GraphQueueOptions,
};
use db3_app::flows::FlowError;
use db3_app::http::{Method, Request, Response, Router};
use db3_app::queue::Queue;
use db3_app::{App, AppOptions};
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::json;

use super::support::{with_database, TestResult};
use super::{compiler, fixture, fixture_dir, register_worker, run_ready, runtime};

/// Portable definition, settings and HTTP cases consumed by all three editions.
#[derive(Deserialize)]
struct WebhookFixture {
	definition: GraphDefinition,
	settings: BTreeMap<String, String>,
	deliveries: Vec<Delivery>,
	race: Delivery,
}

#[derive(Deserialize)]
struct Delivery {
	name: String,
	flow: Option<String>,
	trigger: Option<String>,
	authorization: Option<String>,
	key: Option<String>,
	body: String,
	status: u16,
	output: Option<String>,
	repeats: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Acceptance {
	run_id: String,
	status: String,
	duplicate: bool,
}

/// Posts raw fixture JSON through the app router and request-context boundary.
async fn deliver(routes: &Router, app: &Arc<App>, flow: &str, delivery: &Delivery) -> Response {
	let mut headers = BTreeMap::from([("content-type".into(), "application/json".into())]);
	if let Some(authorization) = &delivery.authorization {
		headers.insert("authorization".into(), authorization.clone());
	}
	if let Some(key) = &delivery.key {
		headers.insert("idempotency-key".into(), key.clone());
	}
	routes
		.dispatch(
			Request {
				remote_address: None,
				method: Method::Post,
				path: format!(
					"/_db3/flows/{}/{}",
					delivery.flow.as_deref().unwrap_or(flow),
					delivery.trigger.as_deref().unwrap_or("incoming")
				),
				query: None,
				headers,
				body: delivery.body.as_bytes().into(),
			},
			Arc::clone(app),
		)
		.await
}

/// Verifies HTTP admission before returning the accepted queued run.
fn acceptance(response: &Response, delivery: &Delivery) -> Acceptance {
	assert_eq!(
		response.status,
		delivery.status,
		"{}: {}",
		delivery.name,
		String::from_utf8_lossy(&response.body)
	);
	let accepted: Acceptance = serde_json::from_slice(&response.body).expect("decode acceptance");
	assert_eq!(accepted.status, "accepted");
	assert!(ulid::Ulid::from_string(&accepted.run_id).is_ok());
	accepted
}

/// Proves that ordinary, repeated and conflicting HTTP requests yield the
/// shared contract against the real SQL store and leased queue.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn shared_note_webhooks() -> TestResult {
	with_database("graph_webhooks", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let app = Arc::new(App::new(AppOptions::default())?);
		let (_, blocks) = fixture();
		let data: WebhookFixture =
			serde_json::from_slice(&std::fs::read(fixture_dir().join("notes-webhooks.json"))?)?;
		let definition = data.definition.clone();
		let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
		options.queue = "graph-webhooks".into();
		let flows = Arc::new(
			DurableGraph::new(Arc::clone(&queue), compiler(blocks.blocks, None)?, options)?
				.with_environment(data.settings)
				.with_flow_resolver(move |key| {
					let definition = (definition.name == key || definition.id == key)
						.then(|| definition.clone());
					async move { definition.ok_or(FlowError::Missing) }
				}),
		);
		let mut routes = Router::new();
		flow_webhook_routes(&mut routes, Arc::clone(&flows), "/_db3/flows")?;
		let worker = register_worker(&flows, queue, &app, "graph-webhooks")?;
		let mut accepted: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();
		for delivery in data.deliveries {
			let response = deliver(&routes, &app, &data.definition.name, &delivery).await;
			if delivery.status == 202 {
				let result = acceptance(&response, &delivery);
				if let Some(name) = &delivery.repeats {
					assert!(result.duplicate, "{}", delivery.name);
					assert_eq!(result.run_id, accepted[name].0, "{}", delivery.name);
				} else {
					assert!(!result.duplicate, "{}", delivery.name);
					accepted.insert(delivery.name, (result.run_id, delivery.output));
				}
			} else {
				assert_eq!(
					response.status,
					delivery.status,
					"{}: {}",
					delivery.name,
					String::from_utf8_lossy(&response.body)
				);
			}
		}
		let racing =
			join_all((0..6).map(|_| deliver(&routes, &app, &data.definition.name, &data.race)))
				.await;
		let results: Vec<_> = racing
			.iter()
			.map(|response| acceptance(response, &data.race))
			.collect();
		assert_eq!(results.iter().filter(|result| !result.duplicate).count(), 1);
		assert!(results
			.iter()
			.all(|result| result.run_id == results[0].run_id));
		accepted.insert(
			data.race.name,
			(results[0].run_id.clone(), data.race.output),
		);
		let count: i64 =
			sqlx::query_scalar("SELECT COUNT(*) FROM db3_flow_graph_runs WHERE flow_id=?")
				.bind(&data.definition.id)
				.fetch_one(database.pool())
				.await?;
		assert_eq!(count as usize, accepted.len());
		run_ready(&worker, &flows).await?;
		for (_, (id, output)) in accepted {
			let run = flows.read(&id).await?;
			assert_eq!(run.status, "completed");
			assert_eq!(
				run.output.expect("completed output")["saved"],
				json!(output)
			);
		}
		runtime.close().await?;
		app.close().await?;
		Ok(())
	})
	.await
}
