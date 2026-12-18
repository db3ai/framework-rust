use std::sync::Arc;

use serde_json::json;
use sqlx::mysql::MySqlPoolOptions;

use super::{BackupNotConfigured, Database};

/// Exercises handler registration, request forwarding and failure propagation across database clones.
#[tokio::test]
async fn backup_forwards_the_application_policy_across_database_clones() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let database = Database::from_pool(MySqlPoolOptions::new().connect_lazy("mysql://root@127.0.0.1/unused")?);
	let worker_database = database.clone();
	let request = json!({ "id": "archive", "options": ["notes", true] }).as_object().unwrap().clone();
	assert!(worker_database.backup(request.clone()).await.unwrap_err().is::<BackupNotConfigured>());

	let receipt = json!({ "file": "notes.sql" });
	let returned = receipt.clone();
	let expected = request.clone();
	database.set_backup_handler(Arc::new(move |metadata| {
		assert_eq!(metadata, expected);
		let returned = returned.clone();
		Box::pin(async move { Ok(returned) })
	}));
	assert_eq!(worker_database.backup(request.clone()).await?, receipt);

	worker_database.set_backup_handler(Arc::new(|_| Box::pin(async { Err("archive unavailable".into()) })));
	assert_eq!(database.backup(request).await.unwrap_err().to_string(), "archive unavailable");
	Ok(())
}
