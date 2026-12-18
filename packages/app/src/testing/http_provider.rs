//! Test-only HTTP endpoint for real provider adapters and deterministic synthetic replies.

use std::future::Future;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Owns a loopback listener and releases its connection even after a failing assertion.
pub struct Server {
	pub url: String,
	task: JoinHandle<()>,
}

/// A complete fixture reply with an optional pause between known pieces of its HTTP body.
pub struct StagedReply {
	pub status: u16,
	pub kind: String,
	pub first: String,
	pub remaining: Option<(Arc<Notify>, String)>,
}

impl From<(u16, String, String)> for StagedReply {
	/// Adapts an unpaused response supplied by an existing fixture.
	fn from((status, kind, first): (u16, String, String)) -> Self {
		Self {
			status,
			kind,
			first,
			remaining: None,
		}
	}
}

impl Server {
	/// Reads complete small provider requests and serves test-selected HTTP responses.
	pub async fn start(
		handler: impl Fn(&str) -> (u16, String, String) + Send + Sync + 'static,
	) -> Self {
		Self::start_async(move |request| {
			let reply = handler(&request);
			async move { reply }
		})
		.await
	}

	/// Allows a test to coordinate provider delivery with a concurrent application action.
	pub async fn start_async<F>(handler: impl Fn(String) -> F + Send + Sync + 'static) -> Self
	where
		F: Future<Output = (u16, String, String)> + Send + 'static,
	{
		Self::start_staged(move |request| {
			let reply = handler(request);
			async move { reply.await.into() }
		})
		.await
	}

	/// Writes the first body frames before waiting for the test to release the rest.
	pub async fn start_staged<F>(handler: impl Fn(String) -> F + Send + Sync + 'static) -> Self
	where
		F: Future<Output = StagedReply> + Send + 'static,
	{
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!("http://{}/v1", listener.local_addr().unwrap());
		let task = tokio::spawn(async move {
			while let Ok((mut socket, _)) = listener.accept().await {
				let mut data = Vec::new();
				let mut buffer = [0; 4096];
				while let Ok(count) = socket.read(&mut buffer).await {
					if count == 0 {
						break;
					}
					data.extend_from_slice(&buffer[..count]);
					if let Some(boundary) = data.windows(4).position(|value| value == b"\r\n\r\n") {
						let header = String::from_utf8_lossy(&data[..boundary]).to_lowercase();
						let length = header
							.lines()
							.find_map(|line| {
								line.strip_prefix("content-length:")?
									.trim()
									.parse::<usize>()
									.ok()
							})
							.unwrap_or(0);
						if data.len() >= boundary + 4 + length {
							break;
						}
					}
					if data.len() > 1024 * 1024 {
						break;
					}
				}
				let request = String::from_utf8_lossy(&data).into_owned();
				let StagedReply {
					status,
					kind,
					first,
					remaining,
				} = handler(request).await;
				if status == 0 {
					// Simulate a transport failure by closing this socket before any response headers.
					continue;
				}
				let length = first.len() + remaining.as_ref().map_or(0, |(_, rest)| rest.len());
				let header = format!(
					"HTTP/1.1 {status} Result\r\nContent-Type: {kind}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n",
				);
				let _ = socket.write_all(header.as_bytes()).await;
				for chunk in first.as_bytes().chunks(7) {
					let _ = socket.write_all(chunk).await;
					tokio::task::yield_now().await;
				}
				if let Some((wait, rest)) = remaining {
					wait.notified().await;
					let _ = socket.write_all(rest.as_bytes()).await;
				}
			}
		});
		Self { url, task }
	}
}

impl Drop for Server {
	/// Releases only the listener and connection owned by this test fixture.
	fn drop(&mut self) {
		self.task.abort();
	}
}
