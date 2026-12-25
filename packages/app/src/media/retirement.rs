//! Domain-authorized retirement commits before storage deletion, leaving durable retry state on cancellation or failure.
use super::*;
use crate::db::TransactionScope;

/// Opaque in-process deletion authority, issued only by a field-aware retirement transaction.
///
/// Persist the application's ordinary file ID for retries. A replacement host reacquires a claim
/// through `retire_file_in_scope`; claims cannot be deserialized, invented or published to browsers.
#[derive(Clone)]
pub struct RetiredMediaFile {
	pub(super) file:MediaFile,
	pub(super) children: Vec<MediaFile>,
	pub(super) transaction:TransactionScope,
	pub(super) owner:Arc<()>,
}
impl RetiredMediaFile {
	/// Returns only the durable file identifier for safe application checkpointing and diagnostics.
	pub fn id(&self)->&str{&self.file.id}
}

impl Media {
	/// Deletes immutable retired variants and original bytes outside every application transaction.
	///
	/// The issuing outer transaction must have committed. Each invocation verifies the committed
	/// immutable file identity; a rolled-back or still-active claim performs no storage I/O. Failure
	/// or cancellation preserves `deleting` metadata for explicit retry, and an already removed row
	/// is an idempotent success. No database connection is held during storage operations.
	pub async fn delete_retired_file(&self,claim:&RetiredMediaFile)->Result<(),MediaError>{
		if !Arc::ptr_eq(&self.retirement_owner,&claim.owner)||!claim.transaction.committed(){return Err(MediaError::Scope);}
		for child in &claim.children {
			self.delete_retired_bytes(child).await?;
		}
		self.delete_retired_bytes(&claim.file).await
	}

	/// Verifies the immutable identity again before deleting a retired parent or picture.
	async fn delete_retired_bytes(&self, expected: &MediaFile) -> Result<(),MediaError> {
		let Some(row)=sqlx::query("SELECT * FROM db3_media_files WHERE id=? AND library_id=? AND status='deleting'").bind(&expected.id).bind(&expected.library_id).fetch_optional(self.database.executor()).await?else{
			let exists:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_media_files WHERE id=?").bind(&expected.id).fetch_one(self.database.executor()).await?;return if exists==0{Ok(())}else{Err(MediaError::Scope)};
		};
		let file=file_row(row)?;if file.disk!=expected.disk||file.path!=expected.path||file.size!=expected.size||file.mime_type!=expected.mime_type{return Err(MediaError::Scope);}
		let disk=self.storage.open_disk(&file.disk).await?;
		let cache=self.image_cache_disk(&file.disk).await?;
		let mut listing=cache.list(&self.image_cache_folder(&file.id),true).await?;
		use futures_util::StreamExt;
		while let Some(entry)=listing.next().await{match entry{Ok(entry)if !entry.directory=>{cache.delete_stored(&entry.path).await?;},Err(StorageError::Missing)=>break,Err(error)=>return Err(error.into()),_=>{}}}
		drop(listing);disk.delete_stored(&file.path).await?;
		sqlx::query("DELETE FROM db3_media_files WHERE id=? AND library_id=? AND status='deleting' AND disk=? AND path=?").bind(&file.id).bind(&file.library_id).bind(&file.disk).bind(&file.path).execute(self.database.executor()).await?;Ok(())
	}
}
