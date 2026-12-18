//! Real local staging tests with independent directory handles.

use std::{
	io::{self, Cursor},
	path::PathBuf,
	time::Duration,
};

use db3_app::{
	media::{
		upload_accept, ResumableUploadError, ResumableUploads, UploadKind, UploadOptions,
		VIDEO_UPLOAD_TYPES,
	},
	storage::Reader,
};
use serde_json::json;
use tokio::io::AsyncReadExt;

struct Scratch(PathBuf);

impl Scratch {
	/// Gives each test an isolated staging root without adding a test dependency.
	fn new() -> Self {
		Self(std::env::temp_dir().join(format!("db3-resumable-{}", ulid::Ulid::new())))
	}
}

impl Drop for Scratch {
	/// Removes the test directory on either completion or failure.
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

/// Constructs a bounded route policy through the public media API.
fn policy<'a>(name: &'a str, kinds: &'a [UploadKind]) -> UploadOptions<'a> {
	UploadOptions {
		name,
		kinds,
		folder_path: "/imports",
		max_bytes: 1024,
		disk: None,
	}
}

/// Exposes an in-memory fixture part to the streaming storage API.
fn part(bytes: &[u8]) -> Reader {
	Box::pin(Cursor::new(bytes.to_vec()))
}

/// Preserves actual received bytes after a transport error and releases the claim for another host.
#[tokio::test]
async fn reopens_interrupted_part_and_finished_receipt() {
	let scratch = Scratch::new();
	let server = ResumableUploads::open(&scratch.0, Duration::ZERO)
		.await
		.unwrap();
	let replacement = ResumableUploads::open(&scratch.0, Duration::ZERO)
		.await
		.unwrap();
	let kinds = [UploadKind::Text];
	let first = b"notes from ";
	let last = b"a resumed upload";
	let length = (first.len() + last.len()) as u64;
	let progress = server
		.begin("owner", "workspace", length, policy("sample.txt", &kinds))
		.await
		.unwrap();
	let mut active = server
		.claim(&progress.id, "owner", "workspace")
		.await
		.unwrap();

	assert!(matches!(
		replacement.claim(&progress.id, "other", "workspace").await,
		Err(ResumableUploadError::Missing)
	));
	assert!(matches!(
		replacement.claim(&progress.id, "owner", "other").await,
		Err(ResumableUploadError::Missing)
	));
	assert!(matches!(
		replacement.claim(&progress.id, "owner", "workspace").await,
		Err(ResumableUploadError::Conflict)
	));

	let transport = futures_util::stream::iter([
		Ok(Cursor::new(first.to_vec())),
		Err(io::Error::new(
			io::ErrorKind::ConnectionReset,
			"fixture disconnected",
		)),
	]);
	let broken = Box::pin(tokio_util::io::StreamReader::new(transport));
	assert!(matches!(
		active.append(0, broken, &kinds).await,
		Err(ResumableUploadError::Storage(_))
	));
	drop(active);
	drop(server);

	let mut upload = replacement
		.claim(&progress.id, "owner", "workspace")
		.await
		.unwrap();
	assert_eq!(upload.progress().offset, first.len() as u64);
	assert!(matches!(
		upload.append(0, part(last), &kinds).await,
		Err(ResumableUploadError::Conflict)
	));
	upload
		.append(first.len() as u64, part(last), &kinds)
		.await
		.unwrap();
	let mut content = Vec::new();
	upload
		.open()
		.await
		.unwrap()
		.read_to_end(&mut content)
		.await
		.unwrap();
	assert_eq!(content, [first.as_slice(), last.as_slice()].concat());
	upload.finish(json!({"file": "persisted"})).await.unwrap();
	drop(replacement);

	let server = ResumableUploads::open(&scratch.0, Duration::ZERO)
		.await
		.unwrap();
	let replay = server
		.progress(&progress.id, "owner", "workspace")
		.await
		.unwrap();
	assert_eq!(replay.offset, length);
	assert_eq!(replay.result, Some(json!({"file": "persisted"})));
}

/// Refuses altered file signatures and parts that exceed their reserved space.
#[tokio::test]
async fn refuses_mismatched_video_and_excess_bytes() {
	let scratch = Scratch::new();
	let server = ResumableUploads::open(&scratch.0, Duration::ZERO)
		.await
		.unwrap();
	assert_eq!(
		upload_accept(VIDEO_UPLOAD_TYPES),
		".mp4,.m4v,.mov,.qt,.webm"
	);

	let video = b"\x00\x00\x00\x0cftypabcd";
	let progress = server
		.begin(
			"owner",
			"workspace",
			video.len() as u64,
			policy("clip.qt", VIDEO_UPLOAD_TYPES),
		)
		.await
		.unwrap();
	let mut upload = server
		.claim(&progress.id, "owner", "workspace")
		.await
		.unwrap();
	upload
		.append(0, part(&video[..6]), VIDEO_UPLOAD_TYPES)
		.await
		.unwrap();
	upload
		.append(6, part(&video[6..]), VIDEO_UPLOAD_TYPES)
		.await
		.unwrap();
	upload.cancel().await.unwrap();

	let disguised = b"plain text, actually";
	let progress = server
		.begin(
			"owner",
			"workspace",
			disguised.len() as u64,
			policy("wrong.mp4", VIDEO_UPLOAD_TYPES),
		)
		.await
		.unwrap();
	let mut upload = server
		.claim(&progress.id, "owner", "workspace")
		.await
		.unwrap();
	assert!(matches!(
		upload.append(0, part(disguised), VIDEO_UPLOAD_TYPES).await,
		Err(ResumableUploadError::Refused(_))
	));
	assert!(matches!(
		server.progress(&progress.id, "owner", "workspace").await,
		Err(ResumableUploadError::Missing)
	));

	let kinds = [UploadKind::Text];
	let progress = server
		.begin("owner", "workspace", 4, policy("sample.txt", &kinds))
		.await
		.unwrap();
	let mut upload = server
		.claim(&progress.id, "owner", "workspace")
		.await
		.unwrap();
	assert!(matches!(
		upload.append(0, part(b"excess"), &kinds).await,
		Err(ResumableUploadError::Refused(_))
	));
	assert!(matches!(
		server.progress(&progress.id, "owner", "workspace").await,
		Err(ResumableUploadError::Missing)
	));
}
