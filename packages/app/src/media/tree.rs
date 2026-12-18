//! Scoped browser placements over managed, immutable files.

use super::transaction::scoped;
use super::{
	Json, Media, MediaError, MediaFile, MediaItem, MediaLibrary, file_row, item_row, library_row,
};
use crate::db::{Database, TransactionScope};

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS db3_media_items(
	id CHAR(26) PRIMARY KEY, library_id CHAR(26) NOT NULL, file_id CHAR(26) NULL,
	path VARCHAR(2048) NOT NULL, name VARCHAR(255) NOT NULL, kind VARCHAR(16) NOT NULL,
	root_id CHAR(26) NULL, parent_id CHAR(26) NULL, meta_json LONGTEXT NULL, changed_at BIGINT NOT NULL DEFAULT 0,
	UNIQUE KEY library_path(library_id,path), INDEX library_parent(library_id,parent_id),
	FOREIGN KEY(library_id) REFERENCES db3_media_libraries(id),
	FOREIGN KEY(file_id) REFERENCES db3_media_files(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

/// Expands an existing browser tree in place and links older absolute paths to their parents.
/// Existing IDs and path spellings are retained, including previously numbered paths.
pub(super) async fn upgrade(database: &Database) -> Result<(), MediaError> {
	// Give the library foreign key a B-tree index before MariaDB widens the unique path index.
	sqlx::query(
		"ALTER TABLE db3_media_items
		ADD COLUMN IF NOT EXISTS root_id CHAR(26) NULL,
		ADD COLUMN IF NOT EXISTS parent_id CHAR(26) NULL,
		ADD COLUMN IF NOT EXISTS meta_json LONGTEXT NULL,
		ADD COLUMN IF NOT EXISTS changed_at BIGINT NOT NULL DEFAULT 0,
		ADD INDEX IF NOT EXISTS library_parent(library_id,parent_id)",
	)
	.execute(database.executor())
	.await?;
	let length: u64 = sqlx::query_scalar(
		"SELECT CAST(CHARACTER_MAXIMUM_LENGTH AS UNSIGNED)
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()
		AND TABLE_NAME='db3_media_items' AND COLUMN_NAME='path'",
	)
	.fetch_one(database.executor())
	.await?;
	if length < 2048 {
		sqlx::query("ALTER TABLE db3_media_items MODIFY path VARCHAR(2048) NOT NULL")
			.execute(database.executor())
			.await?;
	}
	sqlx::query("UPDATE db3_media_items child
		JOIN db3_media_items root ON root.library_id=child.library_id AND root.path='/' AND root.kind='root'
		JOIN db3_media_items parent ON parent.library_id=child.library_id AND parent.kind IN ('root','directory')
			AND parent.path=COALESCE(NULLIF(LEFT(child.path,CHAR_LENGTH(child.path)-CHAR_LENGTH(SUBSTRING_INDEX(child.path,'/',-1))-1),''),'/')
		SET child.root_id=root.id,child.parent_id=parent.id
		WHERE child.path<>'/' AND (child.root_id IS NULL OR child.parent_id IS NULL)")
		.execute(database.executor()).await?;
	Ok(())
}

impl Media {
	/// Finds or creates the stable root of an authorized media library.
	pub async fn root_for(&self, library: &MediaLibrary) -> Result<MediaItem, MediaError> {
		self.ensure_folder(library, "/").await
	}

	/// Finds or creates a slash-prefixed browser folder and its ancestors.
	pub async fn ensure_folder(
		&self,
		library: &MediaLibrary,
		path: &str,
	) -> Result<MediaItem, MediaError> {
		self.ensure_folder_with_meta(library, path, Json::Null)
			.await
	}

	/// Ensures the directory and applies metadata only when creating the requested folder.
	pub async fn ensure_folder_with_meta(
		&self,
		library: &MediaLibrary,
		path: &str,
		meta: Json,
	) -> Result<MediaItem, MediaError> {
		let segments = placement_segments(path)?;
		validate_meta(&meta)?;
		// The library lock keeps concurrent callers from committing competing root and ancestor rows.
		let transaction = self.database.begin().await.map_err(scoped)?;
		let scope = transaction.scope();
		lock_library(&scope, library).await?;
		let item = ensure_folder(&scope, library, &segments, meta).await?;
		transaction.commit().await.map_err(scoped)?;
		Ok(item)
	}

	/// Places an existing owned file with duplicate-name numbering.
	pub async fn attach_file(
		&self,
		library: &MediaLibrary,
		file_id: &str,
		folder: &str,
		name: Option<&str>,
	) -> Result<MediaItem, MediaError> {
		self.attach_file_with_meta(library, file_id, folder, name, Json::Null)
			.await
	}

	/// Publishes an item and its metadata while the scoped file remains available.
	pub async fn attach_file_with_meta(
		&self,
		library: &MediaLibrary,
		file_id: &str,
		folder: &str,
		name: Option<&str>,
		meta: Json,
	) -> Result<MediaItem, MediaError> {
		let segments = placement_segments(folder)?;
		validate_meta(&meta)?;
		// Lock the library and file before publishing so numbering and retirement cannot race the placement.
		let transaction = self.database.begin().await.map_err(scoped)?;
		let scope = transaction.scope();
		lock_library(&scope, library).await?;
		let file = lock_ready_file(&scope, library, file_id).await?;
		let item = place_file(&scope, library, &file, &segments, name, meta).await?;
		transaction.commit().await.map_err(scoped)?;
		Ok(item)
	}

	/// Lists roots, folders and ready items in path order within the authorized library.
	pub async fn items(&self, library: &MediaLibrary) -> Result<Vec<MediaItem>, MediaError> {
		self.prepare_browser_tree(library).await?;
		sqlx::query(
			"SELECT item.* FROM db3_media_items item
			LEFT JOIN db3_media_files file ON file.id=item.file_id AND file.library_id=item.library_id
			WHERE item.library_id=? AND (item.kind<>'file' OR file.status='ready') ORDER BY item.path",
		)
		.bind(&library.id)
		.fetch_all(self.database.executor())
		.await?
		.into_iter()
		.map(item_row)
		.collect()
	}
}

/// Serializes changes within the persisted library and checks the supplied scope identity.
pub(super) async fn lock_library(
	scope: &TransactionScope,
	library: &MediaLibrary,
) -> Result<(), MediaError> {
	let row = scope
		.fetch_optional(
			sqlx::query("SELECT * FROM db3_media_libraries WHERE id=? FOR UPDATE")
				.bind(&library.id),
		)
		.await
		.map_err(scoped)?
		.ok_or(MediaError::Missing)?;
	let actual = library_row(row)?;
	if actual.scope_type != library.scope_type
		|| actual.scope_id != library.scope_id
		|| actual.key != library.key
	{
		return Err(MediaError::Scope);
	}
	super::version_tree::reconcile_placements(scope, library).await
}

/// Locks an available file in the authorized library before creating any folders.
pub(super) async fn lock_ready_file(
	scope: &TransactionScope,
	library: &MediaLibrary,
	id: &str,
) -> Result<MediaFile, MediaError> {
	let row = scope
		.fetch_optional(
			sqlx::query(
				"SELECT * FROM db3_media_files WHERE id=? AND library_id=? AND status='ready' FOR UPDATE",
			)
			.bind(id)
			.bind(&library.id),
		)
		.await
		.map_err(scoped)?
		.ok_or(MediaError::Missing)?;
	file_row(row)
}

/// Allocates a file item while the caller owns the library and file locks.
pub(super) async fn place_file(
	scope: &TransactionScope,
	library: &MediaLibrary,
	file: &MediaFile,
	segments: &[String],
	name: Option<&str>,
	meta: Json,
) -> Result<MediaItem, MediaError> {
	let requested = placement_name(name.unwrap_or(""), &file.name)?;
	let parent = ensure_folder(scope, library, segments, Json::Null).await?;
	let (name, path) = free_placement_name(scope, library, &parent.path, &requested).await?;
	let item = MediaItem {
		id: ulid::Ulid::new().to_string(),
		library_id: library.id.clone(),
		file_id: Some(file.id.clone()),
		root_id: Some(parent.root_id.clone().unwrap_or_else(|| parent.id.clone())),
		parent_id: Some(parent.id),
		path,
		name,
		kind: "file".into(),
		meta,
	};
	insert_item(scope, &item).await?;
	Ok(item)
}

/// Chooses a managed path using the same duplicate naming for ordinary and versioned files.
pub(super) async fn free_placement_name(
	scope: &TransactionScope,
	library: &MediaLibrary,
	parent: &str,
	requested: &str,
) -> Result<(String, String), MediaError> {
	let mut number = 1;
	loop {
		let name = numbered_name(requested, number)?;
		let path = format!("{}/{name}", parent.trim_end_matches('/'));
		if path.encode_utf16().count() > 2048 {
			return Err(MediaError::Invalid);
		}
		if lookup_item(scope, library, &path).await?.is_none() {
			return Ok((name, path));
		}
		number += 1;
	}
}

/// Resolves ancestors on the same connection as the placement transaction.
pub(super) async fn ensure_folder(
	scope: &TransactionScope,
	library: &MediaLibrary,
	segments: &[String],
	meta: Json,
) -> Result<MediaItem, MediaError> {
	let root = ensure_directory(scope, library, None, None, "Root", Json::Null).await?;
	let mut parent = root.clone();
	for (index, segment) in segments.iter().enumerate() {
		let meta = if index + 1 == segments.len() {
			meta.clone()
		} else {
			Json::Null
		};
		parent =
			ensure_directory(scope, library, Some(&root), Some(&parent), segment, meta).await?;
	}
	Ok(parent)
}

/// Keeps an existing directory's ID and metadata or creates it under its verified parent.
async fn ensure_directory(
	scope: &TransactionScope,
	library: &MediaLibrary,
	root: Option<&MediaItem>,
	parent: Option<&MediaItem>,
	name: &str,
	meta: Json,
) -> Result<MediaItem, MediaError> {
	let (path, kind) = match parent {
		Some(parent) => (
			format!("{}/{name}", parent.path.trim_end_matches('/')),
			"directory",
		),
		None => ("/".into(), "root"),
	};
	if let Some(existing) = lookup_item(scope, library, &path).await? {
		return if existing.kind == kind {
			Ok(existing)
		} else {
			Err(MediaError::PathConflict)
		};
	}
	let item = MediaItem {
		id: ulid::Ulid::new().to_string(),
		library_id: library.id.clone(),
		file_id: None,
		root_id: root.map(|item| item.id.clone()),
		parent_id: parent.map(|item| item.id.clone()),
		path,
		name: name.into(),
		kind: kind.into(),
		meta,
	};
	insert_item(scope, &item).await?;
	Ok(item)
}

/// Uses the database collation to look up a path only within the locked library.
pub(super) async fn lookup_item(
	scope: &TransactionScope,
	library: &MediaLibrary,
	path: &str,
) -> Result<Option<MediaItem>, MediaError> {
	scope
		.fetch_optional(
			sqlx::query("SELECT * FROM db3_media_items WHERE library_id=? AND path=?")
				.bind(&library.id)
				.bind(path),
		)
		.await
		.map_err(scoped)?
		.map(item_row)
		.transpose()
}

/// Writes the browser identity on the caller's connection without touching storage.
pub(super) async fn insert_item(
	scope: &TransactionScope,
	item: &MediaItem,
) -> Result<(), MediaError> {
	scope.execute(sqlx::query("INSERT INTO db3_media_items(id,library_id,file_id,path,name,kind,root_id,parent_id,meta_json,changed_at)
		VALUES(?,?,?,?,?,?,?,?,?,?)")
		.bind(&item.id).bind(&item.library_id).bind(&item.file_id).bind(&item.path).bind(&item.name)
		.bind(&item.kind).bind(&item.root_id).bind(&item.parent_id).bind(item.meta.to_string())
		.bind(chrono::Utc::now().timestamp_millis()))
		.await.map_err(scoped)?;
	Ok(())
}

/// Normalizes a browser path before a transaction can create any ancestor rows.
pub(super) fn placement_segments(path: &str) -> Result<Vec<String>, MediaError> {
	if path.contains('\\') || path.chars().any(char::is_control) {
		return Err(MediaError::Invalid);
	}
	let segments: Vec<_> = path
		.trim_matches(placement_space)
		.split('/')
		.filter(|segment| !segment.is_empty())
		.map(|segment| segment.trim_matches(placement_space).to_owned())
		.collect();
	if segments.iter().any(|value| !valid_name(value))
		|| 1 + segments.join("/").encode_utf16().count() > 2048
	{
		return Err(MediaError::Invalid);
	}
	Ok(segments)
}

/// Checks that optional placement metadata is an object or null.
pub(super) fn validate_meta(meta: &Json) -> Result<(), MediaError> {
	if meta.is_null() || meta.is_object() {
		Ok(())
	} else {
		Err(MediaError::Invalid)
	}
}

/// Applies the reference's whitespace rule to browser names and folder segments.
fn placement_space(char: char) -> bool {
	char == '\u{feff}' || char.is_whitespace() && char != '\u{85}'
}

/// Uses an existing managed filename when the caller supplies no display name.
pub(super) fn placement_name(requested: &str, fallback: &str) -> Result<String, MediaError> {
	let requested = requested.trim_matches(placement_space);
	let input = if requested.is_empty() {
		fallback
	} else {
		requested
	};
	if input.chars().any(char::is_control) {
		return Err(MediaError::Invalid);
	}
	let input = input
		.split(placement_space)
		.filter(|part| !part.is_empty())
		.collect::<Vec<_>>()
		.join(" ");
	let mut last_separator = false;
	let mut output = String::new();
	for char in input.chars() {
		if matches!(char, '/' | '\\') {
			if !last_separator {
				output.push('-');
			}
			last_separator = true;
		} else {
			output.push(char);
			last_separator = false;
		}
	}
	if !valid_name(&output) {
		return Err(MediaError::Invalid);
	}
	Ok(output)
}

/// Bounds one UTF-16 name and refuses special path components.
fn valid_name(name: &str) -> bool {
	!name.is_empty() && name.encode_utf16().count() <= 255 && !matches!(name, "." | "..")
}

/// Inserts a counter before the final extension and bounds the stem without splitting a character.
fn numbered_name(name: &str, number: usize) -> Result<String, MediaError> {
	if number == 1 {
		return Ok(name.into());
	}
	let (stem, extension) = match name.rfind('.') {
		Some(index) if index > 0 => name.split_at(index),
		_ => (name, ""),
	};
	let suffix = format!("-{number}");
	let mut limit = 255usize.saturating_sub(extension.encode_utf16().count() + suffix.len());
	let stem: String = stem
		.chars()
		.take_while(|char| {
			let size = char.len_utf16();
			if limit < size {
				return false;
			}
			limit -= size;
			true
		})
		.collect();
	if stem.is_empty() {
		return Err(MediaError::Invalid);
	}
	Ok(format!("{stem}{suffix}{extension}"))
}
