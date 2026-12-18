//! Applies the Responses contextual line format without delegating to a shell or a patch process.

/// Validates every section against the original text and returns the file that can be published.
pub(super) fn apply_coding_diff(
	original: &str,
	diff: &str,
	create: bool,
) -> Result<String, &'static str> {
	let mut lines = diff
		.split_terminator('\n')
		.map(|line| line.strip_suffix('\r').unwrap_or(line))
		.peekable();
	if create {
		let mut contents = vec![];
		for line in lines.take_while(|line| !section_end(line)) {
			contents.push(
				line.strip_prefix('+')
					.ok_or("a new file diff must contain only added lines")?,
			);
		}
		return Ok(contents.join("\n"));
	}

	let source: Vec<_> = original.split('\n').collect();
	let mut result = Vec::with_capacity(source.len());
	let mut cursor = 0;
	while let Some(&line) = lines.peek() {
		if section_end(line) || line == "*** End of File" {
			break;
		}
		let mut start = cursor;
		if let Some(anchor) = line.strip_prefix("@@ ") {
			start = advance_to_anchor(&source, cursor, anchor);
			lines.next();
		} else if line == "@@" {
			lines.next();
		} else if cursor != 0 {
			return Err("a new patch section needs a context marker");
		}

		let mut edits = vec![];
		let mut before = vec![];
		while let Some(&line) = lines
			.peek()
			.filter(|line| !line.starts_with("@@") && !line.starts_with("***"))
		{
			lines.next();
			let line = if line.is_empty() { " " } else { line };
			let kind = line.as_bytes()[0];
			if !matches!(kind, b' ' | b'+' | b'-') {
				return Err("invalid line in file diff");
			}
			let text = &line[1..];
			edits.push((kind, text));
			if kind != b'+' {
				before.push(text);
			}
		}
		let eof = lines.next_if_eq(&"*** End of File").is_some();
		if !eof && edits.is_empty() {
			return Err("empty patch section");
		}
		let location = if eof {
			find_context(
				&source,
				&before,
				start.max(source.len().saturating_sub(before.len())),
			)
			.or_else(|| find_context(&source, &before, start))
		} else {
			find_context(&source, &before, start)
		}
		.ok_or("the file no longer matches the patch context")?;
		result.extend_from_slice(&source[cursor..location]);
		cursor = location;
		for (kind, text) in edits {
			match kind {
				b' ' => {
					result.push(source[cursor]);
					cursor += 1;
				}
				b'-' => cursor += 1,
				_ => result.push(text),
			}
		}
	}
	result.extend_from_slice(&source[cursor..]);
	Ok(result.join("\n"))
}

/// Recognizes file-level markers without consuming added or removed text.
fn section_end(line: &str) -> bool {
	[
		"*** End Patch",
		"*** Add File:",
		"*** Update File:",
		"*** Delete File:",
	]
	.iter()
	.any(|prefix| line.starts_with(prefix))
}

/// Prefers an exact anchor and looks for a whitespace-equivalent anchor as a fallback.
fn advance_to_anchor(source: &[&str], start: usize, anchor: &str) -> usize {
	if anchor.trim().is_empty() {
		return start;
	}
	if !source[..start].contains(&anchor) {
		if let Some(offset) = source[start..].iter().position(|line| *line == anchor) {
			return start + offset + 1;
		}
	}
	if source[..start]
		.iter()
		.any(|line| line.trim() == anchor.trim())
	{
		return start;
	}
	source[start..]
		.iter()
		.position(|line| line.trim() == anchor.trim())
		.map_or(start, |offset| start + offset + 1)
}

/// Searches for exact context before dropping trailing or surrounding whitespace.
fn find_context(source: &[&str], before: &[&str], start: usize) -> Option<usize> {
	if before.is_empty() {
		return Some(start);
	}
	let normalizers: [fn(&str) -> &str; 3] = [|line| line, str::trim_end, str::trim];
	normalizers
		.into_iter()
		.find_map(|normalize| find_lines(&source[start..], before, normalize))
		.map(|offset| start + offset)
}

/// Matches line sequences in linear time even when the file repeats the same line many times.
fn find_lines(source: &[&str], context: &[&str], normalize: fn(&str) -> &str) -> Option<usize> {
	if context.len() > source.len() {
		return None;
	}
	let pattern: Vec<_> = context.iter().map(|line| normalize(line)).collect();
	let mut prefix = vec![0; pattern.len()];
	let mut matched = 0;
	for index in 1..pattern.len() {
		while matched > 0 && pattern[index] != pattern[matched] {
			matched = prefix[matched - 1];
		}
		if pattern[index] == pattern[matched] {
			matched += 1;
		}
		prefix[index] = matched;
	}
	matched = 0;
	for (index, line) in source.iter().map(|line| normalize(line)).enumerate() {
		while matched > 0 && line != pattern[matched] {
			matched = prefix[matched - 1];
		}
		if line == pattern[matched] {
			matched += 1;
		}
		if matched == pattern.len() {
			return Some(index + 1 - matched);
		}
	}
	None
}
