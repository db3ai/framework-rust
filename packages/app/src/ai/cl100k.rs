//! Counts ordinary text with the pinned JavaScript cl100k_base grammar and vocabulary.

use std::sync::OnceLock;

static TOKENIZER: OnceLock<tiktoken_rs::CoreBPE> = OnceLock::new();
const DATA: &[u8] = include_bytes!("cl100k.bin");

/// ECMAScript whitespace and line terminators in a Rust regex character class.
pub(super) const SPACE_CLASS: &str = r"\x{9}-\x{d}\x{20}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";

/// Recognizes the exact ECMAScript whitespace set used by the reference chunker.
pub(super) fn is_space(character: char) -> bool {
	matches!(character, '\t'..='\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' |
		'\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}

/// Counts literal source text, including token-like spellings, using native BPE.
pub(super) fn count(text: &str) -> usize {
	if text.is_empty() {
		return 0;
	}
	TOKENIZER
		.get_or_init(load_tokenizer)
		.encode_ordinary(text)
		.len()
}

/// Reads a fixed-width unsigned field from the checked-in asset.
fn field(offset: usize) -> usize {
	u32::from_le_bytes(
		DATA[offset..offset + 4]
			.try_into()
			.expect("generated cl100k field"),
	) as usize
}

/// Builds the tokenizer on first use, keeping compiler-dependent Unicode classes out of the grammar.
fn load_tokenizer() -> tiktoken_rs::CoreBPE {
	assert_eq!(&DATA[..8], b"CL100K\x01\x00");
	let rank_count = field(8);
	let range_count = field(12);
	let pattern_length = field(16);
	let mut offset = 20;
	let encoder = (0..rank_count)
		.map(|rank| {
			let length = usize::from(DATA[offset]);
			offset += 1;
			let token = DATA[offset..offset + length].to_vec();
			offset += length;
			(token, rank as tiktoken_rs::Rank)
		})
		.collect();
	let pattern_offset = offset + range_count * 9;
	let pattern = std::str::from_utf8(&DATA[pattern_offset..]).expect("generated cl100k regex");
	assert_eq!(pattern.len(), pattern_length);
	tiktoken_rs::CoreBPE::new(encoder, Default::default(), pattern)
		.expect("valid pinned cl100k vocabulary and grammar")
}
