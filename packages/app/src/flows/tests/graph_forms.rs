//! Shared hosted form cases through the Rust HTTP router and real worker.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use db3_app::apps::AppPath;
use db3_app::flows::graph::{
	flow_form_routes, DurableGraph, GraphDefinition, GraphFormHost, GraphQueueOptions,
};
use db3_app::flows::FlowError;
use db3_app::http::{Method, Request, Response, Router};
use db3_app::queue::Queue;
use db3_app::{App, AppOptions};
use serde::Deserialize;

use super::support::{with_database, TestResult};
use super::{compiler, fixture, fixture_dir, register_worker, run_ready, runtime};

/// Shared source, public responses and durable run expectations.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormFixture {
	definition: GraphDefinition,
	settings: BTreeMap<String, String>,
	pages: Vec<FormCase>,
	submissions: Vec<FormCase>,
	expected_challenges: Vec<String>,
	#[serde(rename = "remoteIP")]
	remote_ip: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormCase {
	name: String,
	flow: Option<String>,
	trigger: String,
	content_type: Option<String>,
	body: Option<String>,
	#[serde(default)]
	large_body: bool,
	status: u16,
	frame_ancestors: Option<String>,
	#[serde(default)]
	includes: Vec<String>,
	#[serde(default)]
	excludes: Vec<String>,
	#[serde(default)]
	field_order: Vec<String>,
	output: Option<String>,
}

/// Sends the exact fixture body with the transport's peer address.
async fn form_response(
	router: &Router,
	app: &Arc<App>,
	fixture: &FormFixture,
	case: &FormCase,
	method: Method,
) -> Response {
	let content_type = case
		.content_type
		.as_deref()
		.unwrap_or("application/x-www-form-urlencoded");
	let body = if case.large_body {
		format!("body={}", "a".repeat(64 * 1024)).into_bytes()
	} else {
		case.body.as_deref().unwrap_or("").as_bytes().to_vec()
	};
	router
		.dispatch(
			Request {
				remote_address: Some(fixture.remote_ip.parse().expect("fixture peer address")),
				method,
				path: format!(
					"/_db3/flows/{}/{}/form",
					case.flow.as_deref().unwrap_or(&fixture.definition.name),
					case.trigger
				),
				query: Some("campaign=fixture".into()),
				headers: BTreeMap::from([("content-type".into(), content_type.into())]),
				body,
			},
			Arc::clone(app),
		)
		.await
}

/// Asserts the response contract without prescribing its styling.
fn check_response(response: Response, fixture: &FormCase) {
	let body = String::from_utf8(response.body).expect("UTF-8 form response");
	assert_eq!(
		response.status, fixture.status,
		"{}: {}",
		fixture.name, body
	);
	if let Some(ancestors) = &fixture.frame_ancestors {
		assert!(
			response.headers["content-security-policy"]
				.contains(&format!("frame-ancestors {ancestors}")),
			"{}",
			fixture.name
		);
		assert_eq!(response.headers["cache-control"], "no-store");
	}
	for text in &fixture.includes {
		assert!(body.contains(text), "{} missing {text:?}", fixture.name);
	}
	for text in &fixture.excludes {
		assert!(!body.contains(text), "{} contains {text:?}", fixture.name);
	}
	let mut offset = 0;
	for field in &fixture.field_order {
		offset += body[offset..]
			.find(&format!("name=\"{field}\""))
			.unwrap_or_else(|| panic!("{} missing ordered field {field}", fixture.name))
			+ 1;
	}
}

/// Proves field conversion, optional challenge verification and durable execution.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn shared_notes_hosted_forms() -> TestResult {
	with_database("graph_forms", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let app = Arc::new(App::new(AppOptions::default())?);
		let (_, fixtures) = fixture();
		let data: FormFixture =
			serde_json::from_slice(&std::fs::read(fixture_dir().join("notes-forms.json"))?)?;
		let definition = data.definition.clone();
		let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
		options.queue = "graph-forms".into();
		let flows = Arc::new(
			DurableGraph::new(
				Arc::clone(&queue),
				compiler(fixtures.blocks, None)?,
				options,
			)?
			.with_environment(data.settings.clone())
			.with_flow_resolver(move |key| {
				let matches =
					(definition.name == key || definition.id == key).then(|| definition.clone());
				async move { matches.ok_or(FlowError::Missing) }
			}),
		);
		let calls = Arc::new(Mutex::new(Vec::new()));
		let verified = Arc::clone(&calls);
		let secret = data.settings["NOTES_CHALLENGE_SECRET"].clone();
		let peer = data.remote_ip.parse().expect("fixture peer address");
		let forms = GraphFormHost::with_verifier(Arc::clone(&flows), move |request| {
			assert_eq!(request.secret, secret);
			assert_eq!(request.remote_ip, Some(peer));
			let allowed = request.response == "fixture-pass";
			verified.lock().unwrap().push(request.response);
			async move { allowed }
		});
		let mut routes = Router::new();
		flow_form_routes(&mut routes, forms, "/_db3/flows")?;
		let worker = register_worker(&flows, queue, &app, "graph-forms")?;
		for page in &data.pages {
			check_response(
				form_response(&routes, &app, &data, page, Method::Get).await,
				page,
			);
		}
		for submission in &data.submissions {
			check_response(
				form_response(&routes, &app, &data, submission, Method::Post).await,
				submission,
			);
		}
		assert_eq!(*calls.lock().unwrap(), data.expected_challenges);
		run_ready(&worker, &flows).await?;
		let runs: Vec<(String, Option<String>)> = sqlx::query_as(
			"SELECT status, CAST(JSON_UNQUOTE(JSON_EXTRACT(output, '$.saved')) AS CHAR CHARACTER SET utf8mb4)
			FROM db3_flow_graph_runs WHERE flow_id=?",
		).bind(&data.definition.id).fetch_all(database.pool()).await?;
		let mut actual = Vec::new();
		for (status, output) in runs {
			assert_eq!(status, "completed");
			actual.push(output.expect("completed form run output"));
		}
		actual.sort();
		let mut expected: Vec<_> = data
			.submissions
			.into_iter()
			.filter_map(|case| case.output)
			.collect();
		expected.sort();
		assert_eq!(actual, expected);
		runtime.close().await?;
		app.close().await?;
		Ok(())
	})
	.await
}
