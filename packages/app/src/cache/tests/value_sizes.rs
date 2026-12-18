use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;

use super::Cache;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	key: String,
	segment: String,
	repetitions: usize,
	explicit_limit_bytes: usize,
}

/// Checks that a store retains larger writes and factory results, including across Redis peers.
pub(super) async fn verify_large_value(
	store: &Cache,
	peer: &Cache,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let source = std::fs::read(root.join("fixtures/cache-value-sizes-v1.json"))?;
	let fixture: Fixture = serde_json::from_slice(&source)?;
	assert_eq!(fixture.version, 1);
	let value = json!({ "body": fixture.segment.repeat(fixture.repetitions) });
	assert!(serde_json::to_vec(&value)?.len() > fixture.explicit_limit_bytes);
	let key = fixture.key;
	store.set(&key, value.clone(), None).await?;
	if peer.get(&key).await?.as_ref() != Some(&value) {
		return Err("direct write did not retain the original cache value".into());
	}
	store.forget(&key).await?;
	let expected = value.clone();
	let loaded = store
		.get_or_set(&key, move || async move { Ok(value) }, Default::default())
		.await?;
	if loaded != expected || peer.get(&key).await? != Some(expected) {
		return Err("factory did not retain the original cache value".into());
	}
	store.forget(&key).await?;
	Ok(())
}
