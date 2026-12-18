use super::*;

/// Compares the complete native passage records with the checked-in TypeScript oracle.
#[test]
fn shared_embedding_passages() {
	let Ok(directory) = std::env::var("DB3_CONTRACTS_DIR") else {
		return;
	};
	let path = std::path::Path::new(&directory).join("fixtures/embedding-passages-v1.json");
	let fixture: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
	let cases = fixture["cases"].as_array().unwrap();
	assert!(!cases.is_empty());
	for sample in cases {
		let name = sample["name"].as_str().unwrap();
		let options = &sample["options"];
		let result = chunk_embedding_text(
			sample["text"].as_str().unwrap(),
			EmbeddingTextChunkOptions {
				context: options["context"].as_str().map(str::to_owned),
				max_tokens: options["maxTokens"].as_u64().map(|count| count as usize),
				overlap_tokens: options["overlapTokens"]
					.as_u64()
					.map(|count| count as usize),
			},
		);
		if let Some(expected) = sample["error"].as_str() {
			assert_eq!(result.unwrap_err().message, expected, "{name}");
		} else {
			let chunks = result.unwrap_or_else(|error| panic!("{name}: {error}"));
			let expected = sample["chunks"].as_array().unwrap();
			assert_eq!(chunks.len(), expected.len(), "{name}");
			for (index, (chunk, expected)) in chunks.iter().zip(expected).enumerate() {
				assert_eq!(
					&serde_json::to_value(chunk).unwrap(),
					expected,
					"{name} chunk {index}"
				);
			}
		}
	}
}

/// Uses source fixtures to retain complete documents, exact provider prefix and UTF-16 ranges.
#[test]
fn fitting_document_preserves_context_and_source() {
	let text = "# Fence panels\n\nUntreated softwood needs regular care. 😀";
	let chunks = chunk_embedding_text(
		text,
		EmbeddingTextChunkOptions {
			context: Some("title: Fence panels".into()),
			..Default::default()
		},
	)
	.unwrap();
	assert_eq!(chunks.len(), 1);
	assert_eq!(
		chunks[0].input,
		format!("title: Fence panels\ncontent:\n{text}")
	);
	assert_eq!(chunks[0].end, text.encode_utf16().count());
}

/// Every original scalar survives dense text, non-Latin scripts and literal control-token spellings.
#[test]
fn unicode_dense_ascii_and_literal_special_tokens_keep_exact_coverage() {
	for text in [
		"🪵日本語の木材。".repeat(500),
		"aZ09/+=_".repeat(1000),
		"<|endoftext|>".repeat(1000),
	] {
		let chunks = chunk_embedding_text(
			&text,
			EmbeddingTextChunkOptions {
				max_tokens: Some(128),
				overlap_tokens: Some(0),
				..Default::default()
			},
		)
		.unwrap();
		assert_eq!(
			chunks
				.iter()
				.map(|chunk| chunk.text.as_str())
				.collect::<String>(),
			text
		);
		assert!(chunks.iter().all(|chunk| chunk.tokens <= 128));
		let mut end = 0;
		for chunk in chunks {
			assert_eq!(chunk.start, end);
			assert!(chunk.end > end);
			end = chunk.end;
		}
	}
}

/// Heading ancestry follows new source after overlap and ignores apparent headings inside code fences.
#[test]
fn heading_hierarchy_and_overlap_follow_source_sections() {
	let text = format!(
		"# Guide\n\n## Maintenance\n\n{}## Delivery\n\n{}",
		"Wood needs regular annual care.\n\n".repeat(12),
		"Delivery is available nationwide.\n\n".repeat(20)
	);
	let chunks = chunk_embedding_text(
		&text,
		EmbeddingTextChunkOptions {
			max_tokens: Some(128),
			overlap_tokens: Some(20),
			..Default::default()
		},
	)
	.unwrap();
	let delivery = text.find("## Delivery").unwrap();
	assert_eq!(chunks[0].end, delivery);
	assert!(chunks[1].start < delivery);
	assert_eq!(chunks[1].heading.as_deref(), Some("Guide > Delivery"));
	let fenced = format!(
		"# Actual\n\n```text\n# Hidden\n{}\n```\nAfter code.",
		"code content ".repeat(400)
	);
	let chunks = chunk_embedding_text(
		&fenced,
		EmbeddingTextChunkOptions {
			context: Some("A long title ".repeat(1000)),
			max_tokens: Some(128),
			..Default::default()
		},
	)
	.unwrap();
	assert!(chunks
		.iter()
		.all(|chunk| chunk.tokens <= 128
			&& !chunk.heading.as_deref().unwrap_or("").contains("Hidden")));
}

/// Metadata has a raw bound before tokenization and invalid budgets fail without provider activity.
#[test]
fn hostile_metadata_and_invalid_budgets_are_bounded() {
	let text = "A small body with useful evidence.";
	let chunks = chunk_embedding_text(
		text,
		EmbeddingTextChunkOptions {
			context: Some("adversarial-metadata ".repeat(100_000)),
			max_tokens: Some(128),
			..Default::default()
		},
	)
	.unwrap();
	assert_eq!(
		chunks
			.iter()
			.map(|chunk| chunk.text.as_str())
			.collect::<String>(),
		text
	);
	assert!(chunks
		.iter()
		.all(|chunk| chunk.tokens <= 128 && chunk.input.len() < 1500));
	assert!(chunk_embedding_text(" \n", Default::default())
		.unwrap()
		.is_empty());
	assert!(chunk_embedding_text(
		"text",
		EmbeddingTextChunkOptions {
			max_tokens: Some(8192),
			..Default::default()
		}
	)
	.is_err());
	assert!(chunk_embedding_text(
		"text",
		EmbeddingTextChunkOptions {
			overlap_tokens: Some(4000),
			..Default::default()
		}
	)
	.is_err());
}
