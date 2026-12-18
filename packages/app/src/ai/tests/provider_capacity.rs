use super::{apply_defaults, default_capacity, observe_windows, ProviderWindow};

/// Keeps provider limits already learned by a previous edition release and refills at that limit.
#[test]
fn image_capacity_preserves_learned_windows() {
	let mut capacity: [ProviderWindow; 3] =
		serde_json::from_str(r#"[{"limit":12,"remaining":7,"resetAt":1000},{},{}]"#).unwrap();
	let default = default_capacity("openai", "images", "gpt-image-2-20261201");
	observe_windows(&mut capacity, None, default, 100, 200);
	assert_eq!(capacity[0].limit, Some(12));
	assert_eq!(capacity[0].remaining, Some(6));
	assert_eq!(capacity[0].reset_at, Some(1000));
	assert_eq!(capacity[1].remaining, Some(99_900));
	observe_windows(&mut capacity, None, default, 100, 1001);
	assert_eq!(capacity[0].remaining, Some(11));
	assert_eq!(capacity[0].reset_at, Some(61_001));
}

/// Applies a versioned fallback only to its provider, endpoint and model family.
#[test]
fn image_capacity_policy_scope() {
	let model = "gpt-image-2.5-flare-20260901";
	let mut capacity: [ProviderWindow; 3] = Default::default();
	for (provider, endpoint) in [("openrouter", "images"), ("openai", "responses")] {
		assert!(!apply_defaults(
			&mut capacity,
			default_capacity(provider, endpoint, model),
			200
		));
	}
	capacity[0].default_source = Some("local:gpt-image-2.5-flare:conservative".into());
	capacity[0].remaining = Some(0);
	observe_windows(
		&mut capacity,
		None,
		default_capacity("openai", "images", model),
		100,
		200,
	);
	assert_eq!(capacity[0].limit, Some(100));
	assert_eq!(capacity[0].remaining, Some(99));
	assert_eq!(capacity[1].remaining, None);
}
