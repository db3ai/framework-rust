//! Real signed S3 HTTP requests against an owned local protocol fixture.
use super::*;
use futures_util::StreamExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct State {
	objects: BTreeMap<String, Vec<u8>>,
	parts: BTreeMap<u32, Vec<u8>>,
	aborts: usize,
	requests: usize,
	copy_result: Option<Vec<u8>>,
}
struct Server {
	endpoint: String,
	state: Arc<Mutex<State>>,
	task: tokio::task::JoinHandle<()>,
}
impl Server {
	/// Starts a dedicated loopback protocol fixture; no real S3 account is contacted.
	async fn start() -> Self {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let endpoint = format!("http://{}", listener.local_addr().unwrap());
		let state = Arc::new(Mutex::new(State::default()));
		let shared = Arc::clone(&state);
		let task = tokio::spawn(async move {
			while let Ok((stream, _)) = listener.accept().await {
				let state = Arc::clone(&shared);
				tokio::spawn(async move {
					serve(stream, state).await;
				});
			}
		});
		Self {
			endpoint,
			state,
			task,
		}
	}
	/// Stops and joins only this fixture's listener after all awaited requests complete.
	async fn close(mut self) {
		self.task.abort();
		let _ = (&mut self.task).await;
	}
}

impl Drop for Server {
	/// Stops this fixture's listener if an assertion unwinds before normal cleanup.
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// Reads exactly one HTTP request with an explicit bounded fixture body.
async fn serve(mut stream: tokio::net::TcpStream, state: Arc<Mutex<State>>) {
	let mut request = Vec::new();
	let mut buffer = [0_u8; 65536];
	let header_end = loop {
		let read = stream.read(&mut buffer).await.unwrap();
		if read == 0 {
			return;
		}
		request.extend_from_slice(&buffer[..read]);
		if let Some(index) = request.windows(4).position(|value| value == b"\r\n\r\n") {
			break index + 4;
		}
		assert!(request.len() < 32768);
	};
	let header = String::from_utf8(request[..header_end].to_vec()).unwrap();
	let mut lines = header.lines();
	let first = lines.next().unwrap();
	let mut first = first.split_whitespace();
	let method = first.next().unwrap().to_owned();
	let target = first.next().unwrap().to_owned();
	let headers = lines
		.filter_map(|line| line.split_once(':'))
		.map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_owned()))
		.collect::<BTreeMap<_, _>>();
	assert!(headers
		.get("authorization")
		.is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 ")));
	let length = headers
		.get("content-length")
		.and_then(|value| value.parse::<usize>().ok())
		.unwrap_or(0);
	assert!(length <= 9 * 1024 * 1024);
	while request.len() - header_end < length {
		let read = stream.read(&mut buffer).await.unwrap();
		if read == 0 {
			return;
		}
		request.extend_from_slice(&buffer[..read]);
	}
	let body = &request[header_end..header_end + length];
	let url = url::Url::parse(&format!("http://localhost{target}")).unwrap();
	let key = url.path().trim_start_matches("/bucket/").to_owned();
	let query = url.query_pairs().into_owned().collect::<BTreeMap<_, _>>();
	let (code, body, mut extra) = {
		let mut state = state.lock().unwrap();
		state.requests += 1;
		if method == "POST" && query.contains_key("uploads") {
			(200,format!("<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>{key}</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>").into_bytes(),vec![])
		} else if method == "PUT" && query.contains_key("partNumber") {
			state
				.parts
				.insert(query["partNumber"].parse().unwrap(), body.to_vec());
			(200, Vec::new(), vec![("ETag", "\"part-etag\"".into())])
		} else if method == "POST" && query.contains_key("uploadId") {
			let bytes = state.parts.values().flatten().copied().collect();
			state.objects.insert(key.clone(), bytes);
			state.parts.clear();
			(200,format!("<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>{key}</Key><ETag>final</ETag></CompleteMultipartUploadResult>").into_bytes(),vec![])
		} else if method == "DELETE" && query.contains_key("uploadId") {
			state.parts.clear();
			state.aborts += 1;
			(204, Vec::new(), vec![])
		} else if method == "GET" && query.contains_key("list-type") {
			let prefix = query.get("prefix").cloned().unwrap_or_default();
			let entries=state.objects.iter().filter(|(key,_)|key.starts_with(&prefix)).map(|(key,bytes)|format!("<Contents><Key>{key}</Key><LastModified>2026-11-10T12:00:00Z</LastModified><ETag>etag</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",bytes.len())).collect::<String>();
			(200,format!("<ListBucketResult><Name>bucket</Name><Prefix>{prefix}</Prefix><MaxKeys>256</MaxKeys><IsTruncated>false</IsTruncated>{entries}</ListBucketResult>").into_bytes(),vec![])
		} else if method == "PUT" {
			if let Some(source) = headers.get("x-amz-copy-source") {
				if let Some(rejection) = state.copy_result.clone() {
					(200, rejection, vec![])
				} else {
					let source = source.trim_start_matches('/').strip_prefix("bucket/").unwrap();
					let value = state.objects.get(source).unwrap().clone();
					state.objects.insert(key.clone(), value);
					(200, b"<CopyObjectResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LastModified>2026-11-10T12:00:00Z</LastModified><ETag>&quot;copied&quot;</ETag></CopyObjectResult>".to_vec(), vec![])
				}
			} else {
				state.objects.insert(key.clone(), body.to_vec());
				(200, Vec::new(), vec![])
			}
		} else if method == "GET" {
			match state.objects.get(&key) {
				Some(bytes) => (200, bytes.clone(), vec![]),
				None => (404, Vec::new(), vec![]),
			}
		} else if method == "HEAD" {
			match state.objects.get(&key) {
				Some(bytes) => (
					200,
					Vec::new(),
					vec![
						("X-Object-Length", bytes.len().to_string()),
						("Content-Type", "text/plain".into()),
						("Last-Modified", "Tue, 10 Nov 2026 12:00:00 GMT".into()),
					],
				),
				None => (404, Vec::new(), vec![]),
			}
		} else if method == "DELETE" {
			state.objects.remove(&key);
			(204, Vec::new(), vec![])
		} else {
			(400, Vec::new(), vec![])
		}
	};
	let length = extra
		.iter()
		.position(|(key, _)| *key == "X-Object-Length")
		.map(|index| extra.remove(index).1.parse::<usize>().unwrap())
		.unwrap_or(body.len());
	let mut response =
		format!("HTTP/1.1 {code} Response\r\nContent-Length: {length}\r\nConnection: close\r\n");
	for (key, value) in extra {
		response.push_str(&format!("{key}: {value}\r\n"));
	}
	response.push_str("\r\n");
	stream.write_all(response.as_bytes()).await.unwrap();
	if method != "HEAD" {
		stream.write_all(&body).await.unwrap();
	}
	let _ = stream.shutdown().await;
}

/// Configures only fake fixture credentials and a dedicated loopback endpoint.
fn config(endpoint: &str) -> S3Config {
	let mut config = S3Config::new("bucket");
	config.endpoint = Some(endpoint.into());
	config.force_path_style = true;
	config.prefix = "app".into();
	config.public_url = Some("https://assets.example.test".into());
	config.access_key = Some("fixture-access".into());
	config.secret_key = Some("fixture-secret".into());
	config
}

/// Resolves unopened static and credential-free URLs with the same prefix, virtual/path-style and template encoding as real disks.
#[tokio::test]
async fn unopened_s3_urls_match_native_disks_without_provider_requests() {
	let server = Server::start().await;
	let mut declared = config(&server.endpoint);
	declared.public_url = Some("https://assets.example.test/files/{uri}".into());
	declared.prefix = "/website/content/".into();
	assert_eq!(
		declared.object_url("a b%#.png").unwrap(),
		"https://assets.example.test/files/website/content/a%20b%25%23.png"
	);
	let expected = declared.object_url("a b%#.png").unwrap();
	let disk = S3Disk::new("remote", declared).unwrap();
	assert_eq!(disk.url("a b%#.png").unwrap(), expected);
	let mut no_credentials = S3Config::new("bucket");
	no_credentials.endpoint = Some(server.endpoint.clone());
	no_credentials.force_path_style = true;
	no_credentials.prefix = "/uploads/".into();
	assert_eq!(
		no_credentials.object_url("a b.txt").unwrap(),
		format!("{}/bucket/uploads/a%20b.txt", server.endpoint)
	);
	no_credentials.endpoint = Some("https://objects.example.test".into());
	no_credentials.force_path_style = false;
	assert_eq!(
		no_credentials.object_url("a.txt").unwrap(),
		"https://bucket.objects.example.test/uploads/a.txt"
	);
	assert!(no_credentials.object_url("../outside").is_err());
	no_credentials.prefix = "../outside".into();
	assert!(no_credentials.object_url("a.txt").is_err());
	assert_eq!(server.state.lock().unwrap().requests, 0);
	server.close().await;
}

/// Signed reads/writes, lazy listing and copy/delete work through the real provider adapter.
#[tokio::test]
async fn s3_protocol_round_trip_and_prefix_contract() {
	let server = Server::start().await;
	let disk = S3Disk::new("remote", config(&server.endpoint)).unwrap();
	disk.put("notes.txt", b"remote".to_vec(), PutOptions::default())
		.await
		.unwrap();
	assert_eq!(disk.get("notes.txt", 100).await.unwrap(), b"remote");
	assert_eq!(disk.stat("notes.txt").await.unwrap().size, 6);
	assert_eq!(
		disk.url("a b.txt").unwrap(),
		"https://assets.example.test/app/a%20b.txt"
	);
	let entries = disk.list("", true).await.unwrap().collect::<Vec<_>>().await;
	assert_eq!(entries[0].as_ref().unwrap().path, "notes.txt");
	disk.move_file("notes.txt", "moved.txt").await.unwrap();
	assert!(disk.delete("moved.txt").await.unwrap());
	assert!(!disk.exists("missing.txt").await.unwrap());
	assert!(disk
		.put("../escape", vec![], PutOptions::default())
		.await
		.is_err());
	assert!(server.state.lock().unwrap().requests > 4);
	server.close().await;
}

/// Keeps the original object when S3 rejects a copy after sending its HTTP status.
#[tokio::test]
async fn s3_refuses_unconfirmed_moves() {
	let server = Server::start().await;
	let disk = S3Disk::new("remote", config(&server.endpoint)).unwrap();
	disk.put("original.txt", b"source".to_vec(), PutOptions::default()).await.unwrap();
	disk.put("destination.txt", b"previous".to_vec(), PutOptions::default()).await.unwrap();
	for invalid in [
		b"<?xml version=\"1.0\"?><Error><Code>InternalError</Code></Error>".to_vec(),
		b"<CopyObjectResult><ETag>copy</ETag><LastModified>2026-11-10T12:00:00Z</LastModified>".to_vec(),
		b"<CopyObjectResult><ETag>copy</ETag><LastModified>2026-11-10T12:00:00Z</LastModified></CopyObjectResult><Error/>".to_vec(),
		vec![b' '; 65 * 1024],
	] {
		server.state.lock().unwrap().copy_result = Some(invalid);
		assert!(matches!(disk.move_file("original.txt", "destination.txt").await, Err(StorageError::Provider)));
		assert_eq!(disk.get("original.txt", 100).await.unwrap(), b"source");
		assert_eq!(disk.get("destination.txt", 100).await.unwrap(), b"previous");
	}
	server.state.lock().unwrap().copy_result = None;
	disk.move_file("original.txt", "destination.txt").await.unwrap();
	assert!(!disk.exists("original.txt").await.unwrap());
	assert_eq!(disk.get("destination.txt", 100).await.unwrap(), b"source");
	server.close().await;
}

/// A failed multipart upload is aborted and cannot replace the previous published object.
#[tokio::test]
async fn s3_multipart_overflow_aborts_without_replacing_target() {
	let server = Server::start().await;
	let disk = S3Disk::new("remote", config(&server.endpoint)).unwrap();
	disk.put("report", b"previous".to_vec(), PutOptions::default())
		.await
		.unwrap();
	let bytes = vec![7; 8 * 1024 * 1024 + 1];
	let result = disk
		.write_stream(
			"report",
			Box::pin(std::io::Cursor::new(bytes)),
			8 * 1024 * 1024,
			PutOptions::default(),
		)
		.await;
	assert!(matches!(result, Err(StorageError::Limit)));
	assert_eq!(disk.get("report", 100).await.unwrap(), b"previous");
	assert_eq!(server.state.lock().unwrap().aborts, 1);
	server.close().await;
}
