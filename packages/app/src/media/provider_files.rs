//! Provider receipts scoped to a managed file's live library and upload account.

use super::{Media, MediaError, MediaLibrary};

impl Media {
	/// Returns a cached provider receipt for a ready file in the authorized library.
	pub async fn provider_file_id(
		&self,
		library: &MediaLibrary,
		id: &str,
		account: &str,
	) -> Result<Option<String>, MediaError> {
		if account.len() != 16 || !account.bytes().all(|byte| byte.is_ascii_hexdigit()) {
			return Err(MediaError::Invalid);
		}
		// The case-sensitive ASCII column is exposed as VARBINARY by MariaDB and SQLx.
		let receipt = sqlx::query_scalar::<_, Option<Vec<u8>>>(
			"SELECT p.provider_file_id FROM db3_media_files f LEFT JOIN db3_media_provider_files p ON p.file_id=f.id AND p.account=? WHERE f.id=? AND f.library_id=? AND f.status='ready'",
		)
		.bind(account)
		.bind(id)
		.bind(&library.id)
		.fetch_optional(self.database.executor())
		.await?
		.ok_or(MediaError::Missing)?;
		receipt
			.map(String::from_utf8)
			.transpose()
			.map_err(|_| MediaError::Invalid)
	}

	/// Records the first successful provider upload while the file is still ready in the authorized library.
	pub async fn record_provider_file(
		&self,
		library: &MediaLibrary,
		id: &str,
		account: &str,
		receipt: &str,
	) -> Result<String, MediaError> {
		if account.len() != 16
			|| !account.bytes().all(|byte| byte.is_ascii_hexdigit())
			|| !(1..=255).contains(&receipt.len())
			|| !receipt
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
		{
			return Err(MediaError::Invalid);
		}
		sqlx::query(
			"INSERT INTO db3_media_provider_files (file_id,account,provider_file_id) SELECT id,?,? FROM db3_media_files WHERE id=? AND library_id=? AND status='ready' ON DUPLICATE KEY UPDATE provider_file_id=db3_media_provider_files.provider_file_id",
		)
		.bind(account)
		.bind(receipt)
		.bind(id)
		.bind(&library.id)
		.execute(self.database.executor())
		.await?;
		self.provider_file_id(library, id, account)
			.await?
			.ok_or(MediaError::Missing)
	}
}
