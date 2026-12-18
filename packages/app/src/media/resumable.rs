//! Private, capability-rooted staging for resumable managed media uploads.

use std::{
	fs::{File, TryLockError},
	io::{self, Read, Seek, SeekFrom, Write},
	path::Path,
	sync::Arc,
	time::Duration,
};

#[cfg(unix)]
use cap_std::fs::{DirBuilderExt, OpenOptionsExt};
use cap_std::{
	ambient_authority,
	fs::{Dir, DirBuilder, OpenOptions},
};
use rand::{rngs::OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncReadExt;

use crate::storage::{Reader, StorageError};

use super::{
	upload::upload_name,
	upload_stream::SIGNATURE_BYTES,
	upload_types::{select_type, upload_labels, UploadType},
	UploadError, UploadKind, UploadOptions,
};

const MAX_OPEN_UPLOADS: usize = 16;
const MAX_SAFE_LENGTH: u64 = (1 << 53) - 1;

/// Private upload admission failures suitable for mapping at the request boundary.
#[derive(Debug)]
pub enum ResumableUploadError {
	/// No live session belongs to this owner and scope.
	Missing,
	/// The offset changed or another writer is processing this session.
	Conflict,
	/// A public filename, length, content or capacity refusal.
	Refused(String),
	/// An unexpected failure whose underlying cause stays private.
	Storage(StorageError),
}

impl std::fmt::Display for ResumableUploadError {
	/// Writes the public refusal or safe storage category.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Missing => formatter.write_str("This upload has expired or was cancelled."),
			Self::Conflict => {
				formatter.write_str("The upload offset changed or another part is in progress.")
			}
			Self::Refused(message) => formatter.write_str(message),
			Self::Storage(error) => error.fmt(formatter),
		}
	}
}

impl std::error::Error for ResumableUploadError {
	/// Preserves I/O details for trusted diagnostics.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Storage(error) => Some(error),
			_ => None,
		}
	}
}

impl From<io::Error> for ResumableUploadError {
	/// Wraps I/O errors without disclosing local paths to callers.
	fn from(error: io::Error) -> Self {
		Self::Storage(error.into())
	}
}

/// An upload directory shared by the web processes serving the same deployment.
#[derive(Clone)]
pub struct ResumableUploads {
	root: Arc<Dir>,
	lifetime: Duration,
}

/// The received byte count and any previously committed response.
pub struct UploadProgress {
	pub id: String,
	pub name: String,
	pub length: u64,
	pub offset: u64,
	pub result: Option<Value>,
}

/// An exclusive claim on a single upload. Dropping it releases the cross-process file lock.
pub struct ResumableUpload {
	store: ResumableUploads,
	lock: Arc<File>,
	id: String,
	record: UploadRecord,
	offset: u64,
}

#[derive(Deserialize, Serialize)]
struct UploadRecord {
	owner: String,
	scope: String,
	name: String,
	length: u64,
	expires_at: i64,
	completion: Option<Completion>,
}

#[derive(Deserialize, Serialize)]
struct Completion {
	response: Value,
}

impl ResumableUploads {
	/// Opens a private storage root. A zero lifetime defaults to one day.
	pub async fn open(
		path: impl AsRef<Path>,
		lifetime: Duration,
	) -> Result<Self, ResumableUploadError> {
		let path = path.as_ref().to_owned();
		let root = on_disk(move || {
			let mut builder = std::fs::DirBuilder::new();
			builder.recursive(true);
			#[cfg(unix)]
			{
				use std::os::unix::fs::DirBuilderExt as _;
				builder.mode(0o700);
			}
			builder.create(&path)?;
			Ok(Dir::open_ambient_dir(path, ambient_authority())?)
		})
		.await?;
		Ok(Self {
			root: Arc::new(root),
			lifetime: if lifetime.is_zero() {
				Duration::from_secs(24 * 60 * 60)
			} else {
				lifetime
			},
		})
	}

	/// Validates the intended name and length before reserving staging space.
	pub async fn begin(
		&self,
		owner: &str,
		scope: &str,
		length: u64,
		options: UploadOptions<'_>,
	) -> Result<UploadProgress, ResumableUploadError> {
		let name = upload_name(options.name);
		validate_start(owner, scope, &name, length, options.max_bytes)?;
		check_type(&name, options.kinds)?;
		self.reserve(owner, scope, name, length).await
	}

	/// Reserves a bounded app-owned upload while preserving the name received by its writer.
	pub async fn begin_stream(
		&self,
		owner: &str,
		scope: &str,
		name: String,
		length: u64,
		max_bytes: u64,
	) -> Result<UploadProgress, ResumableUploadError> {
		if name.is_empty() {
			return Err(io::Error::other("upload staging requires a file name").into());
		}
		validate_start(owner, scope, &name, length, max_bytes)?;
		self.reserve(owner, scope, name, length).await
	}

	/// Transfers validated admission to the process-shared storage directory.
	async fn reserve(
		&self,
		owner: &str,
		scope: &str,
		name: String,
		length: u64,
	) -> Result<UploadProgress, ResumableUploadError> {
		let store = self.clone();
		let owner = owner.to_owned();
		let scope = scope.to_owned();
		on_disk(move || store.create(owner, scope, name, length)).await
	}

	/// Reads the offset without claiming the upload for writing.
	pub async fn progress(
		&self,
		id: &str,
		owner: &str,
		scope: &str,
	) -> Result<UploadProgress, ResumableUploadError> {
		let store = self.clone();
		let (id, owner, scope) = (id.to_owned(), owner.to_owned(), scope.to_owned());
		on_disk(move || {
			let (record, offset) = store.state(&id, &owner, &scope)?;
			Ok(record.progress(&id, offset))
		})
		.await
	}

	/// Claims an authorized, live session for appending, completion or cancellation.
	pub async fn claim(
		&self,
		id: &str,
		owner: &str,
		scope: &str,
	) -> Result<ResumableUpload, ResumableUploadError> {
		let store = self.clone();
		let (id, owner, scope) = (id.to_owned(), owner.to_owned(), scope.to_owned());
		on_disk(move || {
			store.authorized_record(&id, &owner, &scope)?;
			let lock = store.lock(&id)?;
			let (record, offset) = store.state(&id, &owner, &scope)?;
			Ok(ResumableUpload {
				store,
				lock: Arc::new(lock),
				id,
				record,
				offset,
			})
		})
		.await
	}

	/// Serializes admission and expiry cleanup across all processes using this directory.
	fn create(
		&self,
		owner: String,
		scope: String,
		name: String,
		length: u64,
	) -> Result<UploadProgress, ResumableUploadError> {
		let _admission = self
			.root
			.open_with(".create.lock", &private_file(true))?
			.into_std();
		_admission.lock()?;
		let now = chrono::Utc::now().timestamp_millis();
		if self.sweep(&owner, now)? >= MAX_OPEN_UPLOADS {
			return Err(ResumableUploadError::Refused(
				"Too many uploads are unfinished. Finish or cancel some first.".into(),
			));
		}
		let mut entropy = [0_u8; 16];
		OsRng
			.try_fill_bytes(&mut entropy)
			.map_err(io::Error::other)?;
		let id = hex::encode(entropy);
		let mut builder = DirBuilder::new();
		#[cfg(unix)]
		builder.mode(0o700);
		self.root.create_dir_with(&id, &builder)?;
		let expires_at =
			now.saturating_add(i64::try_from(self.lifetime.as_millis()).unwrap_or(i64::MAX));
		let record = UploadRecord {
			owner,
			scope,
			name,
			length,
			expires_at,
			completion: None,
		};
		if let Err(error) = self.initialize(&id, &record) {
			self.remove(&id)?;
			return Err(error);
		}
		Ok(record.progress(&id, 0))
	}

	/// Publishes metadata only after its lock and byte files exist.
	fn initialize(&self, id: &str, record: &UploadRecord) -> Result<(), ResumableUploadError> {
		for name in ["bytes", "lock"] {
			self.root
				.open_with(file_path(id, name), &private_file(true))?;
		}
		self.save(id, record)
	}

	/// Checks authorization and expiration before opening an upload's byte file or lock.
	fn authorized_record(
		&self,
		id: &str,
		owner: &str,
		scope: &str,
	) -> Result<UploadRecord, ResumableUploadError> {
		if !valid_id(id) {
			return Err(ResumableUploadError::Missing);
		}
		let record = self.load(id)?;
		if record.owner != owner
			|| record.scope != scope
			|| record.expires_at <= chrono::Utc::now().timestamp_millis()
		{
			return Err(ResumableUploadError::Missing);
		}
		Ok(record)
	}

	/// Reads the durable size, rechecking the receipt if a concurrent finish removed the bytes.
	fn state(
		&self,
		id: &str,
		owner: &str,
		scope: &str,
	) -> Result<(UploadRecord, u64), ResumableUploadError> {
		let record = self.authorized_record(id, owner, scope)?;
		let offset = if record.completion.is_some() {
			record.length
		} else {
			match self.root.metadata(file_path(id, "bytes")) {
				Ok(file) => file.len(),
				Err(error) if error.kind() == io::ErrorKind::NotFound => {
					let latest = self.authorized_record(id, owner, scope)?;
					if latest.completion.is_none() {
						return Err(ResumableUploadError::Missing);
					}
					let length = latest.length;
					return Ok((latest, length));
				}
				Err(error) => return Err(error.into()),
			}
		};
		if offset > record.length {
			return Err(io::Error::other("staged upload exceeds its declared length").into());
		}
		Ok((record, offset))
	}

	/// Reads one complete metadata record published by rename.
	fn load(&self, id: &str) -> Result<UploadRecord, ResumableUploadError> {
		let data = self
			.root
			.read(file_path(id, "state.json"))
			.map_err(missing)?;
		serde_json::from_slice(&data).map_err(|error| io::Error::other(error).into())
	}

	/// Replaces metadata atomically so an interrupted write leaves the prior record readable.
	fn save(&self, id: &str, record: &UploadRecord) -> Result<(), ResumableUploadError> {
		let temporary = file_path(id, "state.tmp");
		let mut options = private_file(true);
		options.truncate(true);
		let mut file = self.root.open_with(&temporary, &options)?;
		let data = serde_json::to_vec(record).map_err(io::Error::other)?;
		file.write_all(&data)?;
		drop(file);
		Ok(self
			.root
			.rename(temporary, &self.root, file_path(id, "state.json"))?)
	}

	/// Acquires a write lock immediately or leaves the current request to finish.
	fn lock(&self, id: &str) -> Result<File, ResumableUploadError> {
		let lock = self
			.root
			.open_with(file_path(id, "lock"), &private_file(false))
			.map_err(missing)?
			.into_std();
		match lock.try_lock() {
			Ok(()) => Ok(lock),
			Err(TryLockError::WouldBlock) => Err(ResumableUploadError::Conflict),
			Err(TryLockError::Error(error)) => Err(error.into()),
		}
	}

	/// Removes expired, idle uploads and counts the caller's unfinished sessions.
	fn sweep(&self, owner: &str, now: i64) -> Result<usize, ResumableUploadError> {
		let mut open = 0;
		for entry in self.root.entries()? {
			let entry = entry?;
			let name = entry.file_name();
			let Some(id) = name.to_str().filter(|name| valid_id(name)) else {
				continue;
			};
			match entry.file_type() {
				Ok(kind) if kind.is_dir() => {}
				Ok(_) => continue,
				Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
				Err(error) => return Err(error.into()),
			}
			match self.load(id) {
				Ok(record) if record.expires_at > now => {
					if record.owner == owner && record.completion.is_none() {
						open += 1;
					}
				}
				Ok(_) => match self.lock(id) {
					Ok(_lock) => self.remove(id)?,
					Err(ResumableUploadError::Missing | ResumableUploadError::Conflict) => {}
					Err(error) => return Err(error),
				},
				Err(ResumableUploadError::Missing) => self.remove(id)?,
				Err(error) => return Err(error),
			}
		}
		Ok(open)
	}

	/// Discards a session whose identifier is never reused.
	fn remove(&self, id: &str) -> Result<(), ResumableUploadError> {
		ignore_missing(self.root.remove_dir_all(id))
	}
}

impl UploadRecord {
	/// Projects the client-visible state without exposing identity or filesystem details.
	fn progress(&self, id: &str, offset: u64) -> UploadProgress {
		UploadProgress {
			id: id.to_owned(),
			name: self.name.clone(),
			length: self.length,
			offset,
			result: self
				.completion
				.as_ref()
				.map(|completion| completion.response.clone()),
		}
	}
}

impl ResumableUpload {
	/// Returns the state protected by this claim.
	pub fn progress(&self) -> UploadProgress {
		self.record.progress(&self.id, self.offset)
	}

	/// Streams a part within its declared size, retaining the received prefix if the body fails.
	pub async fn append(
		&mut self,
		offset: u64,
		input: Reader,
		kinds: &[UploadKind],
	) -> Result<(), ResumableUploadError> {
		if self.record.completion.is_some() || offset != self.offset {
			return Err(ResumableUploadError::Conflict);
		}
		let kind = check_type(&self.record.name, kinds)?;
		self.append_part(offset, input, Some(kind)).await
	}

	/// Appends a bounded part for a route that owns its file validation and publication.
	pub async fn append_stream(
		&mut self,
		offset: u64,
		input: Reader,
	) -> Result<(), ResumableUploadError> {
		self.append_part(offset, input, None).await
	}

	/// Enforces byte and offset bounds and optionally checks the file signature.
	async fn append_part(
		&mut self,
		offset: u64,
		input: Reader,
		kind: Option<UploadType>,
	) -> Result<(), ResumableUploadError> {
		if self.record.completion.is_some() || offset != self.offset {
			return Err(ResumableUploadError::Conflict);
		}
		let root = Arc::clone(&self.store.root);
		let path = file_path(&self.id, "bytes");
		let mut options = private_file(false);
		options.append(true);
		let mut file = on_disk(move || Ok(root.open_with(path, &options)?.into_std())).await?;
		let mut input = input.take(self.record.length - self.offset + 1);
		let mut buffer = vec![0; 32 * 1024];
		loop {
			let count = input.read(&mut buffer).await?;
			if count == 0 {
				break;
			}
			if count as u64 > self.record.length - self.offset {
				drop(file);
				self.discard().await?;
				return Err(ResumableUploadError::Refused(format!(
					"{} is longer than the declared upload size.",
					self.record.name
				)));
			}
			// The blocking write retains its own claim even if the HTTP future is cancelled.
			let lock = Arc::clone(&self.lock);
			(file, buffer) = on_disk(move || {
				let _lock = lock;
				file.write_all(&buffer[..count])?;
				Ok((file, buffer))
			})
			.await?;
			self.offset += count as u64;
		}
		if let Some(kind) =
			kind.filter(|_| self.offset >= SIGNATURE_BYTES || self.offset == self.record.length)
		{
			let lock = Arc::clone(&self.lock);
			let label = kind.label;
			let valid = on_disk(move || {
				let _lock = lock;
				file.seek(SeekFrom::Start(0))?;
				let mut prefix = Vec::with_capacity(SIGNATURE_BYTES as usize);
				file.take(SIGNATURE_BYTES).read_to_end(&mut prefix)?;
				Ok(kind.matches(&prefix))
			})
			.await?;
			if !valid {
				self.discard().await?;
				return Err(ResumableUploadError::Refused(format!(
					"{} is not a {label} file.",
					self.record.name
				)));
			}
		}
		Ok(())
	}

	/// Opens the complete byte sequence for the same validator and publication path as raw uploads.
	pub async fn open(&self) -> Result<Reader, ResumableUploadError> {
		if self.offset != self.record.length || self.record.completion.is_some() {
			return Err(ResumableUploadError::Conflict);
		}
		let root = Arc::clone(&self.store.root);
		let path = file_path(&self.id, "bytes");
		let file = on_disk(move || Ok(root.open(path)?.into_std())).await?;
		Ok(Box::pin(tokio::fs::File::from_std(file)))
	}

	/// Saves the committed response before removing staging bytes.
	pub async fn finish(mut self, response: Value) -> Result<(), ResumableUploadError> {
		if self.offset != self.record.length || self.record.completion.is_some() {
			return Err(ResumableUploadError::Conflict);
		}
		self.record.completion = Some(Completion { response });
		let lock = self.lock;
		on_disk(move || {
			let _lock = lock;
			self.store.save(&self.id, &self.record)?;
			ignore_missing(self.store.root.remove_file(file_path(&self.id, "bytes")))
		})
		.await
	}

	/// Cancels this session while holding its exclusive claim.
	pub async fn cancel(self) -> Result<(), ResumableUploadError> {
		self.discard().await
	}

	/// Keeps the claim attached to an in-flight removal even if the request goes away.
	async fn discard(&self) -> Result<(), ResumableUploadError> {
		let (store, id, lock) = (self.store.clone(), self.id.clone(), Arc::clone(&self.lock));
		on_disk(move || {
			let _lock = lock;
			store.remove(&id)
		})
		.await
	}
}

/// Checks durable session ownership and bounds before touching the staging directory.
fn validate_start(
	owner: &str,
	scope: &str,
	name: &str,
	length: u64,
	max_bytes: u64,
) -> Result<(), ResumableUploadError> {
	if owner.is_empty() || scope.is_empty() || max_bytes == 0 {
		return Err(
			io::Error::other("upload staging requires an owner, scope and byte limit").into(),
		);
	}
	if length == 0 || length > MAX_SAFE_LENGTH {
		return Err(ResumableUploadError::Refused(
			"Send a positive Upload-Length.".into(),
		));
	}
	if length > max_bytes {
		return Err(ResumableUploadError::Refused(
			UploadError::too_large(name, max_bytes).to_string(),
		));
	}
	Ok(())
}

/// Keeps local filesystem operations off the async runtime's network executor.
async fn on_disk<T: Send + 'static>(
	operation: impl FnOnce() -> Result<T, ResumableUploadError> + Send + 'static,
) -> Result<T, ResumableUploadError> {
	tokio::task::spawn_blocking(operation)
		.await
		.map_err(|_| ResumableUploadError::Storage(StorageError::Task))?
}

/// Validates the allowed filename extension using the managed media catalogue.
fn check_type(
	name: &str,
	kinds: &[UploadKind],
) -> Result<super::upload_types::UploadType, ResumableUploadError> {
	select_type(name, kinds).ok_or_else(|| {
		ResumableUploadError::Refused(format!("Attach a {} file.", upload_labels(kinds)))
	})
}

/// Allows only server-generated lowercase hex path components.
fn valid_id(id: &str) -> bool {
	id.len() == 32
		&& id
			.bytes()
			.all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// Joins a validated session ID to a fixed filename in the rooted directory.
fn file_path(id: &str, name: &str) -> String {
	format!("{id}/{name}")
}

/// Opens private staging files with read and write access and optional creation.
fn private_file(create: bool) -> OpenOptions {
	let mut options = OpenOptions::new();
	options.read(true).write(true).create(create);
	#[cfg(unix)]
	options.mode(0o600);
	options
}

/// Treats an absent session as a public, scope-neutral lookup miss.
fn missing(error: io::Error) -> ResumableUploadError {
	if error.kind() == io::ErrorKind::NotFound {
		ResumableUploadError::Missing
	} else {
		error.into()
	}
}

/// Treats repeated cleanup as success.
fn ignore_missing(result: io::Result<()>) -> Result<(), ResumableUploadError> {
	match result {
		Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
		_ => Ok(()),
	}
}
