//! Allowlisted file types and their first-byte checks for managed uploads.

/// A file kind the caller may explicitly accept for an upload.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadKind {
	Png,
	Jpeg,
	Webp,
	Gif,
	Pdf,
	Docx,
	Doc,
	Xlsx,
	Xls,
	Csv,
	Tsv,
	Markdown,
	Text,
	Mp4,
	Mov,
	Webm,
}

/// Video kinds available for routes that explicitly allow them.
pub const VIDEO_UPLOAD_TYPES: &[UploadKind] = &[UploadKind::Mp4, UploadKind::Mov, UploadKind::Webm];

/// Canonical managed image kinds in file chooser order.
pub const IMAGE_UPLOAD_TYPES: &[UploadKind] = &[UploadKind::Png, UploadKind::Jpeg, UploadKind::Webp, UploadKind::Gif];

/// Canonical managed document and spreadsheet kinds in file chooser order.
pub const DOCUMENT_UPLOAD_TYPES: &[UploadKind] = &[
	UploadKind::Pdf,
	UploadKind::Docx,
	UploadKind::Doc,
	UploadKind::Xlsx,
	UploadKind::Xls,
	UploadKind::Csv,
	UploadKind::Tsv,
	UploadKind::Markdown,
	UploadKind::Text,
];

pub(super) struct UploadType {
	extensions: &'static [&'static str],
	pub mime_type: &'static str,
	pub label: &'static str,
	signature: &'static [u8],
	pub image: bool,
	pub text: bool,
}

impl UploadKind {
	/// Supplies the file chooser extensions, trusted media type and validator for this kind.
	fn spec(self) -> UploadType {
		let (extensions, mime_type, label, signature, image, text): (
			&[&str],
			&str,
			&str,
			&[u8],
			bool,
			bool,
		) = match self {
			Self::Png => (
				&[".png"],
				"image/png",
				"PNG",
				b"\x89PNG\r\n\x1a\n",
				true,
				false,
			),
			Self::Jpeg => (
				&[".jpg", ".jpeg"],
				"image/jpeg",
				"JPEG",
				b"\xff\xd8\xff",
				true,
				false,
			),
			Self::Webp => (&[".webp"], "image/webp", "WebP", b"RIFF", true, false),
			Self::Gif => (&[".gif"], "image/gif", "GIF", b"GIF89a", true, false),
			Self::Pdf => (&[".pdf"], "application/pdf", "PDF", b"%PDF-", false, false),
			Self::Docx => (
				&[".docx"],
				"application/vnd.openxmlformats-officedocument.wordprocessingml.document",
				"Word",
				b"PK\x03\x04",
				false,
				false,
			),
			Self::Doc => (
				&[".doc"],
				"application/msword",
				"Word 97",
				b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1",
				false,
				false,
			),
			Self::Xlsx => (
				&[".xlsx"],
				"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
				"Excel",
				b"PK\x03\x04",
				false,
				false,
			),
			Self::Xls => (
				&[".xls"],
				"application/vnd.ms-excel",
				"Excel 97",
				b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1",
				false,
				false,
			),
			Self::Csv => (&[".csv"], "text/csv", "CSV", b"", false, true),
			Self::Tsv => (
				&[".tsv"],
				"text/tab-separated-values",
				"TSV",
				b"",
				false,
				true,
			),
			Self::Markdown => (
				&[".md", ".markdown"],
				"text/markdown",
				"Markdown",
				b"",
				false,
				true,
			),
			Self::Text => (&[".txt"], "text/plain", "text", b"", false, true),
			Self::Mp4 => (&[".mp4", ".m4v"], "video/mp4", "MP4", b"", false, false),
			Self::Mov => (&[".mov", ".qt"], "video/quicktime", "QuickTime", b"", false, false),
			Self::Webm => (&[".webm"], "video/webm", "WebM", b"\x1a\x45\xdf\xa3", false, false),
		};
		UploadType {
			extensions,
			mime_type,
			label,
			signature,
			image,
			text,
		}
	}
}

impl UploadType {
	/// Verifies the first bytes before storage is opened.
	pub fn matches(&self, prefix: &[u8]) -> bool {
		match self.mime_type {
			"image/webp" => prefix.starts_with(b"RIFF") && prefix.get(8..12) == Some(b"WEBP"),
			"image/gif" => prefix.starts_with(self.signature) || prefix.starts_with(b"GIF87a"),
			"video/mp4" | "video/quicktime" => matches!(
				prefix.get(4..8),
				Some(b"ftyp" | b"moov" | b"mdat" | b"wide" | b"free" | b"skip" | b"pnot")
			),
			_ if self.text => !prefix.is_empty() && !prefix.contains(&0),
			_ => prefix.starts_with(self.signature),
		}
	}
}

/// Derives the documented extension list from the executable upload policy.
pub fn upload_accept(kinds: &[UploadKind]) -> String {
	kinds
		.iter()
		.flat_map(|kind| kind.spec().extensions.iter().copied())
		.collect::<Vec<_>>()
		.join(",")
}

/// Selects the stored media type using the permitted extension only.
pub(super) fn select_type(name: &str, kinds: &[UploadKind]) -> Option<UploadType> {
	upload_kind_for_name(name, kinds).map(UploadKind::spec)
}

/// Resolves a filename against the permitted extension catalogue.
pub fn upload_kind_for_name(name: &str, kinds: &[UploadKind]) -> Option<UploadKind> {
	let (_, extension) = name.rsplit_once('.')?;
	let extension = format!(".{}", extension.to_ascii_lowercase());
	kinds
		.iter()
		.copied()
		.find(|kind| kind.spec().extensions.contains(&extension.as_str()))
}

/// Formats the allowed kinds in declaration order for a public refusal.
pub(super) fn upload_labels(kinds: &[UploadKind]) -> String {
	let mut labels = Vec::new();
	for kind in kinds {
		let label = kind.spec().label;
		if !labels.contains(&label) {
			labels.push(label);
		}
	}
	labels.join(", ")
}
