//! S3-compatible storage using the standard signer and explicitly bounded multipart uploads.

use super::*;
use ::s3::command::Command;
use ::s3::creds::Credentials;
use ::s3::request::{tokio_backend::ReqwestRequest, Request};
use ::s3::serde_types::{CommonPrefix, CompleteMultipartUploadData, HeadObjectResult};
use ::s3::signing::uri_encode;
use ::s3::{Bucket, Region};
use futures_util::{stream, TryStreamExt};
use reqwest::header::HeaderValue;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;

const MAX_ACK_BYTES: usize = 64 * 1024;
const MAX_LIST_PAGE_BYTES: usize = 4 * 1024 * 1024;
const PART_BYTES: u64 = 8 * 1024 * 1024;
const SINGLE_COPY_BYTES: u64 = 5_000_000_000;

/// Explicit S3 connection configuration; credentials are never included in Debug output.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Config {
	pub bucket: String,
	#[serde(default = "default_region")]
	pub region: String,
	pub endpoint: Option<String>,
	#[serde(default)]
	pub prefix: String,
	#[serde(rename = "url")]
	pub public_url: Option<String>,
	#[serde(default)]
	pub force_path_style: bool,
	#[serde(rename = "accessKeyId", alias = "key")]
	pub access_key: Option<String>,
	#[serde(rename = "secretAccessKey", alias = "secret")]
	pub secret_key: Option<String>,
	pub session_token: Option<String>,
}
impl S3Config {
	/// Creates AWS defaults; explicit credentials or the standard provider chain resolve on open.
	pub fn new(bucket: impl Into<String>) -> Self {
		Self {
			bucket: bucket.into(),
			region: default_region(),
			endpoint: None,
			prefix: String::new(),
			public_url: None,
			force_path_style: false,
			access_key: None,
			secret_key: None,
			session_token: None,
		}
	}
	/// Selects one S3 disk from the trusted deployment's DB3_STORAGE_DISKS JSON.
	pub fn from_provided(disks: &str, name: &str) -> Result<Self, StorageError> {
		let mut declared: std::collections::BTreeMap<String, serde_json::Value> =
			serde_json::from_str(disks).map_err(|_| StorageError::Provider)?;
		let selected = declared.remove(name).ok_or(StorageError::UnknownDisk)?;
		if selected.get("driver").and_then(serde_json::Value::as_str) != Some("s3") {
			return Err(StorageError::Provider);
		}
		let config: Self = serde_json::from_value(selected).map_err(|_| StorageError::Provider)?;
		config.validate()?;
		Ok(config)
	}
	/// Resolves the same encoded object URL as the native disk without discovering credentials or performing I/O.
	///
	/// The temporary anonymous bucket supplies only the standard endpoint/path-style calculation. It never
	/// issues a request, and configured signing credentials remain untouched until an actual disk is opened.
	pub fn object_url(&self, path: &str) -> Result<String, StorageError> {
		self.validate()?;
		let region = self.region()?;
		let base = if let Some(base) = &self.public_url {
			base.clone()
		} else {
			let mut bucket = Bucket::new(
				&self.bucket,
				region,
				Credentials::anonymous().map_err(|_| StorageError::Provider)?,
			)
			.map_err(provider_error)?;
			if self.force_path_style {
				bucket = bucket.with_path_style();
			}
			bucket.url()
		};
		object_url(&base, &self.prefix, path)
	}
	/// Shares credential-independent declaration validation with actual provider construction.
	fn validate(&self) -> Result<(), StorageError> {
		if self.bucket.trim().is_empty()
			|| self.bucket.len() > 255
			|| self.bucket.contains(['/', '\\', '\0'])
			|| self.access_key.is_some() != self.secret_key.is_some()
		{
			return Err(StorageError::Provider);
		}
		Ok(())
	}
	/// Validates custom endpoint authorities and resolves the standard region without network discovery.
	fn region(&self) -> Result<Region, StorageError> {
		if let Some(endpoint) = &self.endpoint {
			let url = url::Url::parse(endpoint).map_err(|_| StorageError::Provider)?;
			if !matches!(url.scheme(), "http" | "https")
				|| url.host_str().is_none()
				|| !url.username().is_empty()
				|| url.password().is_some()
				|| url.query().is_some()
				|| url.fragment().is_some()
			{
				return Err(StorageError::Provider);
			}
			Ok(Region::Custom {
				region: self.region.clone(),
				endpoint: endpoint.trim_end_matches('/').into(),
			})
		} else {
			self.region.parse().map_err(|_| StorageError::Provider)
		}
	}
}
/// S3-compatible disk with sequential 8MiB parts and no adaptive concurrency multiplication.
pub struct S3Disk {
	name: String,
	bucket: Arc<Bucket>,
	prefix: String,
	url: Option<String>,
}
impl S3Disk {
	/// Validates disk configuration before creating a credential/signing client.
	pub fn new(name: impl Into<String>, config: S3Config) -> Result<Self, StorageError> {
		config.validate()?;
		let region = config.region()?;
		let credentials = Credentials::new(
			config.access_key.as_deref(),
			config.secret_key.as_deref(),
			None,
			config.session_token.as_deref(),
			None,
		)
		.map_err(|_| StorageError::Provider)?;
		let mut bucket =
			Bucket::new(&config.bucket, region, credentials).map_err(provider_error)?;
		if config.force_path_style {
			bucket = bucket.with_path_style();
		}
		bucket = bucket
			.with_request_timeout(Duration::from_secs(60))
			.map_err(provider_error)?;
		Ok(Self {
			name: name.into(),
			bucket: Arc::from(bucket),
			prefix: super::path::configured_prefix(&config.prefix)?,
			url: config.public_url,
		})
	}
	/// Resolves only normalized disk-relative keys below the configured bucket prefix.
	fn key(&self, path: &str, directory: bool) -> Result<String, StorageError> {
		let path = normalize_path(path, directory)?;
		Ok(scoped_key(&self.prefix, &path))
	}

	/// Resolves an exact retained object beneath the same configured prefix.
	fn stored_key(&self, path: &str) -> Result<String, StorageError> {
		Ok(scoped_key(&self.prefix, super::path::validate_stored_path(path)?))
	}

	/// Opens the provider stream for an already validated bucket key.
	async fn read_key(&self, key: &str) -> Result<Reader, StorageError> {
		let response = self.bucket.get_object_stream(key).await.map_err(provider_error)?;
		status(response.status_code)?;
		let stream = response.bytes.map_err(|_| std::io::Error::other("S3 response stream failed"));
		Ok(Box::pin(tokio_util::io::StreamReader::new(stream)) as Reader)
	}

	/// Reports presence at HEAD after the provider acknowledges deletion, even for an absent key.
	async fn delete_key(&self, key: &str) -> Result<bool, StorageError> {
		let observed = self.bucket.head_object(key).await.map_err(provider_error)
			.and_then(|(_, code)| status(code));
		let existed = match observed {
			Ok(()) => true,
			Err(StorageError::Missing) => false,
			Err(error) => return Err(error),
		};
		let response = self.bucket.delete_object(key).await.map_err(provider_error)?;
		status(response.status_code())?;
		Ok(existed)
	}

	/// Reads and validates metadata for an existing fully prefixed key.
	async fn head(&self, key: &str) -> Result<(HeadObjectResult, u64), StorageError> {
		let (metadata, code) = self.bucket.head_object(key).await.map_err(provider_error)?;
		status(code)?;
		let size = metadata.content_length.and_then(|size| u64::try_from(size).ok())
			.ok_or(StorageError::Provider)?;
		Ok((metadata, size))
	}
}

/// Requires a positive S3 acknowledgement for a provider-side copy.
async fn copy_completed(bucket: &Bucket, from: &str, to: &str) -> Result<(), StorageError> {
	let source = uri_encode(&format!("{}/{from}", bucket.name()), false);
	match acknowledgement(bucket, to, Command::CopyObject { from: &source }).await? {
		Acknowledgement::CopyObjectResult { etag, modified, error }
			if !etag.trim().is_empty() && !modified.trim().is_empty() && error.is_none() => Ok(()),
		_ => Err(StorageError::Provider),
	}
}

/// Supplies the same AWS region for direct and Cloud-provisioned disk configuration.
fn default_region() -> String {
	"us-east-1".into()
}

/// Wire document roots for object operations that can fail after a success status is sent.
#[derive(Deserialize)]
enum Acknowledgement {
	CopyObjectResult {
		#[serde(rename = "ETag")]
		etag: String,
		#[serde(rename = "LastModified")]
		modified: String,
		#[serde(rename = "Error")]
		error: Option<serde::de::IgnoredAny>,
	},
	CompleteMultipartUploadResult {
		#[serde(rename = "ETag")]
		etag: String,
		#[serde(rename = "Error")]
		error: Option<serde::de::IgnoredAny>,
	},
}

/// Reads a bounded S3 response and requires exactly one recognized acknowledgement document.
async fn acknowledgement(
	bucket: &Bucket,
	key: &str,
	command: Command<'_>,
) -> Result<Acknowledgement, StorageError> {
	response_xml(bucket, key, command, MAX_ACK_BYTES).await
}

/// Decodes one bounded provider document without accepting an incomplete or appended response.
async fn response_xml<T: DeserializeOwned>(
	bucket: &Bucket,
	key: &str,
	command: Command<'_>,
	max_bytes: usize,
) -> Result<T, StorageError> {
	let request = ReqwestRequest::new(bucket, key, command)
		.await
		.map_err(provider_error)?;
	let mut response = request
		.response_data_to_stream()
		.await
		.map_err(provider_error)?;
	status(response.status_code)?;
	let mut body = Vec::new();
	while let Some(chunk) = response.bytes.try_next().await.map_err(provider_error)? {
		if body.len().saturating_add(chunk.len()) > max_bytes {
			return Err(StorageError::Provider);
		}
		body.extend_from_slice(&chunk);
	}
	let mut xml = quick_xml::de::Deserializer::from_reader(body.as_slice());
	let decoded = T::deserialize(&mut xml).map_err(|_| StorageError::Provider)?;
	if !xml.is_empty() {
		return Err(StorageError::Provider);
	}
	Ok(decoded)
}

/// Known multipart upload cleanup survives async cancellation after upload admission.
struct MultipartCleanup {
	bucket: Arc<Bucket>,
	key: String,
	upload_id: String,
	armed: bool,
}
impl Drop for MultipartCleanup {
	/// Schedules best-effort abort only for this operation's own unfinished upload.
	fn drop(&mut self) {
		if self.armed {
			if let Ok(runtime) = tokio::runtime::Handle::try_current() {
				let bucket = Arc::clone(&self.bucket);
				let key = self.key.clone();
				let upload_id = self.upload_id.clone();
				runtime.spawn(async move {
					let _ = bucket.abort_upload(&key, &upload_id).await;
				});
			}
		}
	}
}

impl StorageDisk for S3Disk {
	/// Returns the configured name independently from its physical bucket.
	fn name(&self) -> &str {
		&self.name
	}
	/// Converts the provider response stream directly into an owned async reader.
	fn read_stream<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		Box::pin(async move { self.read_key(&self.key(path, false)?).await })
	}
	/// Opens the exact identity retained by the calling application.
	fn read_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		Box::pin(async move { self.read_key(&self.stored_key(path)?).await })
	}
	/// Publishes only complete data, aborting multipart state on source errors or byte overflow.
	fn write_stream<'a>(
		&'a self,
		path: &'a str,
		mut reader: Reader,
		max_bytes: u64,
		options: PutOptions,
	) -> StorageFuture<'a, u64> {
		Box::pin(async move {
			let key = self.key(path, false)?;
			let mime = options.mime_type.unwrap_or_else(|| mime_type(path).into());
			if mime.contains(['\r', '\n']) {
				return Err(StorageError::Provider);
			}
			let mut write_bucket = (*self.bucket).clone();
			write_bucket.extra_headers.insert(
				"x-amz-acl",
				if options.visibility == Visibility::Public {
					"public-read"
				} else {
					"private"
				}
				.parse()
				.map_err(|_| StorageError::Provider)?,
			);
			let first = chunk(&mut reader, max_bytes).await?;
			let mut count = first.len() as u64;
			if count > max_bytes {
				return Err(StorageError::Limit);
			}
			if count < PART_BYTES {
				let result = write_bucket
					.put_object_with_content_type(&key, &first, &mime)
					.await
					.map_err(provider_error)?;
				status(result.status_code())?;
				return Ok(count);
			}
			let initiated = write_bucket
				.initiate_multipart_upload(&key, &mime)
				.await
				.map_err(provider_error)?;
			if initiated.upload_id.trim().is_empty() {
				return Err(StorageError::Provider);
			}
			let bucket = &self.bucket;
			let mut cleanup = MultipartCleanup {
				bucket: Arc::clone(bucket),
				key: key.clone(),
				upload_id: initiated.upload_id,
				armed: true,
			};
			let result = async {
				let mut parts = vec![bucket
					.put_multipart_chunk(first, &key, 1, &cleanup.upload_id, &mime)
					.await
					.map_err(provider_error)?];
				loop {
					let bytes = chunk(&mut reader, max_bytes - count).await?;
					if bytes.is_empty() {
						break;
					}
					count = count
						.checked_add(bytes.len() as u64)
						.ok_or(StorageError::Limit)?;
					if count > max_bytes || parts.len() >= 10000 {
						return Err(StorageError::Limit);
					}
					parts.push(
						bucket
							.put_multipart_chunk(
								bytes,
								&key,
								parts.len() as u32 + 1,
								&cleanup.upload_id,
								&mime,
							)
							.await
							.map_err(provider_error)?,
					);
				}
				if parts.iter().any(|part| part.etag.trim().is_empty()) {
					return Err(StorageError::Provider);
				}
				let command = Command::CompleteMultipartUpload {
					upload_id: &cleanup.upload_id,
					data: CompleteMultipartUploadData { parts },
				};
				match acknowledgement(bucket, &key, command).await? {
					Acknowledgement::CompleteMultipartUploadResult { etag, error }
						if !etag.trim().is_empty() && error.is_none() =>
					{
						Ok(count)
					}
					_ => Err(StorageError::Provider),
				}
			}
			.await;
			match result {
				Ok(count) => {
					cleanup.armed = false;
					Ok(count)
				}
				Err(error) => {
					// Keep the original upload error and let the cleanup guard retry an unconfirmed abort.
					cleanup.armed = bucket.abort_upload(&key, &cleanup.upload_id).await.is_err();
					Err(error)
				}
			}
		})
	}
	/// Reads S3 HEAD metadata without buffering object contents.
	fn stat<'a>(&'a self, path: &'a str) -> StorageFuture<'a, FileStat> {
		Box::pin(async move {
			let path = normalize_path(path, false)?;
			let (metadata, size) = self.head(&self.key(&path, false)?).await?;
			let modified_ms = metadata
				.last_modified
				.as_deref()
				.and_then(|value| chrono::DateTime::parse_from_rfc2822(value).ok())
				.map(|time| time.timestamp_millis().max(0) as u64)
				.unwrap_or(0);
			Ok(FileStat {
				mime_type: metadata
					.content_type
					.unwrap_or_else(|| mime_type(&path).into()),
				path,
				size,
				modified_ms,
			})
		})
	}
	/// Copies a size-checked S3 object and preserves its stored content metadata.
	fn copy<'a>(&'a self, from: &'a str, to: &'a str, max_bytes: u64) -> StorageFuture<'a, u64> {
		Box::pin(async move {
			let source = self.key(from, false)?;
			let destination = self.key(to, false)?;
			let (metadata, size) = self.head(&source).await?;
			if size > max_bytes {
				return Err(StorageError::Limit);
			}
			if source == destination {
				return Ok(size);
			}
			let etag = metadata.e_tag.as_deref().filter(|value| !value.trim().is_empty())
				.map(HeaderValue::from_str).transpose().map_err(|_| StorageError::Provider)?;
			if let Some(etag) = etag.filter(|_| size <= SINGLE_COPY_BYTES) {
				// Pin the observed object so a replacement cannot invalidate the size check.
				let mut headers = self.bucket.extra_headers().clone();
				headers.insert("x-amz-copy-source-if-match", etag);
				let bucket = self.bucket.with_extra_headers(headers).map_err(provider_error)?;
				copy_completed(&bucket, &source, &destination).await?;
				return Ok(size);
			}
			self.write_stream(
				to, self.read_stream(from).await?, max_bytes,
				PutOptions { mime_type: metadata.content_type, ..PutOptions::default() },
			).await
		})
	}
	/// Reports missing objects accurately before issuing an idempotent provider deletion.
	fn delete<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move { self.delete_key(&self.key(path, false)?).await })
	}
	/// Removes an exact identity retained by the calling application.
	fn delete_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move { self.delete_key(&self.stored_key(path)?).await })
	}
	/// Copies before deleting; remote moves are deliberately not advertised as atomic.
	fn move_file<'a>(&'a self, from: &'a str, to: &'a str) -> StorageFuture<'a, ()> {
		Box::pin(async move {
			let from = self.key(from, false)?;
			let to = self.key(to, false)?;
			if from == to {
				self.head(&from).await?;
				return Ok(());
			}
			copy_completed(&self.bucket, &from, &to).await?;
			let response = self
				.bucket
				.delete_object(&from)
				.await
				.map_err(provider_error)?;
			status(response.status_code())
		})
	}
	/// Fetches one scoped provider page as the caller consumes the listing.
	fn list<'a>(&'a self, path: &'a str, deep: bool) -> StorageFuture<'a, Listing> {
		Box::pin(async move {
			let listing = S3Listing {
				bucket: Arc::clone(&self.bucket),
				prefix: listing_prefix(&self.key(path, true)?),
				disk_prefix: listing_prefix(&self.prefix),
				delimiter: (!deep).then(|| "/".into()),
				continuation: None,
				has_more: true,
			};
			Ok(Box::pin(stream::try_unfold(listing, S3Listing::next_page).try_flatten()) as Listing)
		})
	}
	/// Builds the configured public URL or the explicit bucket endpoint with prefix encoding.
	fn url(&self, path: &str) -> Result<String, StorageError> {
		let base = self.url.clone().unwrap_or_else(|| self.bucket.url());
		object_url(&base, &self.prefix, path)
	}
}

/// Holds the scope and continuation point of a single listing.
struct S3Listing {
	bucket: Arc<Bucket>,
	prefix: String,
	disk_prefix: String,
	delimiter: Option<String>,
	continuation: Option<String>,
	has_more: bool,
}

/// ListObjectsV2 response fields used by the storage contract.
#[derive(Deserialize)]
enum ListingResponse {
	ListBucketResult {
		#[serde(rename = "IsTruncated", default)]
		is_truncated: bool,
		#[serde(rename = "NextContinuationToken")]
		next_continuation_token: Option<String>,
		#[serde(rename = "Contents", default)]
		contents: Vec<ListedObject>,
		#[serde(rename = "CommonPrefixes", default)]
		common_prefixes: Vec<CommonPrefix>,
	},
}

/// An object in a listing, including providers that omit size or modification time.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedObject {
	key: String,
	#[serde(default)]
	size: u64,
	last_modified: Option<String>,
}

impl S3Listing {
	/// Fetches and projects a page on demand, without starting a background producer.
	async fn next_page(mut self) -> Result<Option<(impl Stream<Item = Result<Entry, StorageError>>, Self)>, StorageError> {
		if !self.has_more {
			return Ok(None);
		}
		let command = Command::ListObjectsV2 {
			prefix: self.prefix.clone(),
			delimiter: self.delimiter.clone(),
			continuation_token: self.continuation.clone(),
			start_after: None,
			max_keys: Some(256),
		};
		let ListingResponse::ListBucketResult {
			is_truncated, next_continuation_token, contents, common_prefixes,
		} = response_xml(&self.bucket, "/", command, MAX_LIST_PAGE_BYTES).await?;
		self.has_more = is_truncated;
		if self.has_more {
			let next = next_continuation_token.filter(|token| !token.is_empty() && Some(token) != self.continuation.as_ref());
			self.continuation = Some(next.ok_or(StorageError::Provider)?);
		}
		let mut entries = Vec::with_capacity(contents.len() + common_prefixes.len());
		for object in contents {
			let directory = object.key.ends_with('/');
			if let Some(path) = self.entry_path(&object.key, directory) {
				let entry = if directory {
					Entry::directory(path)
				} else {
					let modified_ms = object.last_modified.as_deref()
						.and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
						.and_then(|date| u64::try_from(date.timestamp_millis()).ok());
					Entry::file(path, Some(object.size), modified_ms, None)
				};
				entries.push(entry);
			}
		}
		for prefix in common_prefixes {
			if let Some(path) = self.entry_path(&prefix.prefix, true) {
				entries.push(Entry::directory(path));
			}
		}
		Ok(Some((stream::iter(entries.into_iter().map(Ok)), self)))
	}

	/// Projects a child of the requested directory to a disk-relative path.
	fn entry_path(&self, key: &str, directory: bool) -> Option<String> {
		if key == self.prefix || !key.starts_with(&self.prefix) {
			return None;
		}
		let path = key.strip_prefix(&self.disk_prefix)?;
		let path = if directory { path.strip_suffix('/')? } else { path };
		super::path::validate_stored_path(path).ok().map(str::to_owned)
	}
}

/// Terminates nonempty prefixes at a directory boundary.
fn listing_prefix(key: &str) -> String {
	if key.is_empty() { String::new() } else { format!("{key}/") }
}

/// Adds a configured bucket prefix after a relative key has been validated.
fn scoped_key(prefix: &str, path: &str) -> String {
	if prefix.is_empty() {
		path.to_owned()
	} else if path.is_empty() {
		prefix.to_owned()
	} else {
		format!("{prefix}/{path}")
	}
}

/// Applies one normalized bucket prefix before using the shared URL encoder for both unopened configuration and live disks.
fn object_url(base: &str, prefix: &str, path: &str) -> Result<String, StorageError> {
	let prefix = super::path::configured_prefix(prefix)?;
	let path = normalize_path(path, false)?;
	encode_public_url(Some(base), &scoped_key(&prefix, &path))
}

/// Reads at most one block or one extra byte beyond the remaining budget.
async fn chunk(reader: &mut Reader, remaining: u64) -> Result<Vec<u8>, StorageError> {
	let mut bytes = Vec::new();
	reader
		.take(PART_BYTES.min(remaining.saturating_add(1)))
		.read_to_end(&mut bytes)
		.await?;
	Ok(bytes)
}
/// Maps provider failures into safe categories without retaining signed URLs or credentials.
fn provider_error(error: ::s3::error::S3Error) -> StorageError {
	if matches!(error, ::s3::error::S3Error::HttpFailWithBody(404, _)) {
		StorageError::Missing
	} else {
		StorageError::Provider
	}
}
/// Rejects every non-success status while distinguishing missing objects.
fn status(code: u16) -> Result<(), StorageError> {
	if (200..300).contains(&code) {
		Ok(())
	} else if code == 404 {
		Err(StorageError::Missing)
	} else {
		Err(StorageError::Provider)
	}
}
