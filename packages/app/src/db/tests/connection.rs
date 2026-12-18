use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use db3_app::config::Env;
use db3_app::db::{Database, MySqlSettings};

/// Matches the connection settings observed through the pinned TypeScript client.
#[test]
#[ignore = "requires the shared contract directory"]
fn shared_database_connection_settings() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let root = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let path = std::path::PathBuf::from(root).join("fixtures/database-connection-v1.json");
	let fixture: Value = serde_json::from_reader(std::fs::File::open(path)?)?;
	assert_eq!(fixture["version"], 1);
	for entry in fixture["cases"]
		.as_array()
		.ok_or("missing database cases")?
	{
		let name = entry["name"].as_str().unwrap_or("database case");
		let variables =
			serde_json::from_value::<HashMap<String, String>>(entry["environment"].clone())?;
		let resolved = MySqlSettings::from_env(&Env::new(variables));
		if let Some(expected) = entry["error"].as_str() {
			let error = resolved
				.err()
				.ok_or("expected a database configuration error")?;
			assert!(
				error
					.to_string()
					.to_lowercase()
					.contains(&expected.to_lowercase()),
				"{name}: {error}"
			);
			continue;
		}
		let settings = resolved?;
		let endpoint = settings.url();
		let host = endpoint
			.host_str()
			.unwrap_or_default()
			.trim_matches(['[', ']']);
		let (minimum, maximum) = settings.pool_limits();
		let resolved = json!({
			"dialect": settings.dialect_name(),
			"host": host,
			"port": endpoint.port(),
			"user": decoded(endpoint.username()),
			"password": decoded(endpoint.password().unwrap_or_default()),
			"database": decoded(endpoint.path().trim_start_matches('/')),
			"minimum": minimum,
			"maximum": maximum,
		});
		assert_eq!(entry["expected"], resolved, "{name}");
	}
	Ok(())
}

/// Decodes test URL components without treating a literal plus or ampersand as form syntax.
fn decoded(component: &str) -> String {
	let wrapped = format!(
		"value={}",
		component.replace('+', "%2B").replace('&', "%26")
	);
	url::form_urlencoded::parse(wrapped.as_bytes())
		.next()
		.map(|(_, value)| value.into_owned())
		.unwrap_or_default()
}

/// Opens multiple physical sessions from the public connector against a disposable server.
#[tokio::test]
#[ignore = "requires the disposable loopback database settings fixture"]
async fn configured_database_pool_uses_utc() -> Result<(), Box<dyn std::error::Error + Send + Sync>>
{
	let raw = std::env::var("DB3_TEST_CONNECTION_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	let host = endpoint.host_str().ok_or("missing test host")?;
	let database = decoded(endpoint.path().trim_start_matches('/'));
	assert!(
		matches!(host, "127.0.0.1" | "localhost" | "[::1]")
			&& database.starts_with("db3_connection_")
	);
	let forms = [
		HashMap::from([("DATABASE_URL".into(), raw.clone())]),
		HashMap::from([
			("DB_HOST".into(), host.into()),
			(
				"DB_PORT".into(),
				endpoint.port().ok_or("missing test port")?.to_string(),
			),
			("DB_DATABASE".into(), database.clone()),
			("DB_USER".into(), decoded(endpoint.username())),
			(
				"DB_PASSWORD".into(),
				decoded(endpoint.password().unwrap_or_default()),
			),
		]),
	];
	for mut variables in forms {
		variables.insert("DB_CONNECTION".into(), "mariadb".into());
		variables.insert("DB_POOL_MIN".into(), "2".into());
		variables.insert("DB_POOL_MAX".into(), "3".into());
		let settings = MySqlSettings::from_env(&Env::new(variables))?;
		let app = Database::connect_with_settings(&settings).await?;
		let pool = app.pool();
		assert_eq!(pool.size(), 2);
		assert_eq!(pool.options().get_max_connections(), 3);
		let mut held = vec![
			pool.acquire().await?,
			pool.acquire().await?,
			pool.acquire().await?,
		];
		let mut ids = HashSet::new();
		for connection in &mut held {
			let (id, schema, zone, server, matches): (u64, String, String, String, bool) = sqlx::query_as(
				"SELECT CONNECTION_ID(), DATABASE(), @@session.time_zone, @@global.time_zone, UTC_TIMESTAMP(3) = CURRENT_TIMESTAMP(3)",
			).fetch_one(&mut **connection).await?;
			assert_eq!(schema, database);
			assert_eq!(zone, "+00:00");
			if let Ok(expected) = std::env::var("DB3_TEST_CONNECTION_SERVER_ZONE") {
				assert_eq!(server, expected);
			}
			assert!(matches, "server-produced timestamps must agree with UTC");
			ids.insert(id);
		}
		assert_eq!(ids.len(), 3);
		assert!(
			tokio::time::timeout(Duration::from_millis(100), pool.acquire())
				.await
				.is_err(),
			"a fourth checkout must wait for a free slot"
		);
		drop(held);
		app.close().await;
	}
	Ok(())
}
