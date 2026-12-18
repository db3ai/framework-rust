//! Durable batch acknowledgements under partial failure.

use db3_app::queue::QueueError;
use serde_json::json;

use super::support::{with_database, TestResult};
use super::{request, setup};

/// The committed prefix keeps its receipts and each item uses the ordinary dispatch contract.
#[tokio::test]
async fn batch_returns_ordered_accepted_receipts_on_failure() -> TestResult {
	with_database("queue_batch", |database| async move {
		let (_manager, queue) = setup(database.clone()).await?;
		let mut first = request(json!({"step":"first"}));
		first.idempotency_key = Some("first".into());
		let second = request(json!({"step":"second"}));
		let mut invalid = request(json!({}));
		invalid.payload_version = 2;
		let failure = queue.batch(vec![
			first.clone(), second, invalid, request(json!({"step":"unattempted"})),
		]).await.expect_err("incompatible item accepted");
		assert!(matches!(failure.cause, QueueError::Definition(_)));
		let [first_id, second_id] = &failure.accepted[..] else {
			panic!("the error lost the committed prefix");
		};
		assert_eq!(queue.inspect(first_id).await?.ok_or("missing first delivery")?.data["step"], "first");
		assert_eq!(queue.inspect(second_id).await?.ok_or("missing second delivery")?.data["step"], "second");
		assert_eq!(queue.batch(vec![first]).await?, [first_id.clone()]);
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.executor()).await?;
		assert_eq!(count, 2);
		Ok(())
	}).await
}
