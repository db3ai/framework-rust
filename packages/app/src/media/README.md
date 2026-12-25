# Managed media

`Media` shares the application database and `Storage`. Explicit `install()` is
for reviewed setup/migrations; requests never create service tables. Libraries
have unique `(scope_type, scope_id, key)` identities, and managed files have
immutable ULIDs. Browser roots/folders/placements remain separate from file
storage. Every file read, placement and deletion resolves inside a caller-
authorized library. The application authorizes the scope before obtaining it.

Uploads stream to the selected disk with private access by default. A durable
pending ledger is written first. Ready rows can be read or attached. Cancellation,
process loss and uncertain SQL acknowledgements retain inspectable pending
metadata instead of creating undiscoverable orphan bytes. After upload admission
is quiesced, an operator can inspect `pending_uploads()` and explicitly
`discard_pending()` by ID. Repair does not infer abandonment from age alone.

Folder and library creation tolerate concurrent first writers; duplicate visible
filenames are allocated under a database uniqueness constraint. Deletion removes
cached variants, source bytes and cascading browser placements.

Use `StoreFileOptions` with `store_file_with` or choose visibility in
`ReconstructedImageOptions` for an explicit public write. Managed file
metadata retains the requested disk visibility. An app's published browser
placement and the file's storage permissions have separate lifecycles.
[Shared visibility contract](../../../../contracts/README.md#write-public-and-private-media)

`render_image()` uses versioned immutable-file cache keys, coalesces matching
requests and shares 34 admission permits and two CPU slots with reconstruction.
It uses a 20-second processing deadline and a 40-megapixel decode limit. A CPU
slot remains occupied until its processor returns. The preview engine applies
orientation without enlargement and emits quality-82 WebP from JPEG, PNG,
WebP or AVIF. It serves original SVG and GIF bytes. Animated WebP previews use
the first frame.

`store_reconstructed_image()` and `store_reconstructed_image_on_disk()` fully
decode before storage. GIF and WebP keep all frames. Invalid inputs fail before
creating a managed file. `image-processing` includes the JPEG, PNG, GIF and WebP
engine. Add `image-avif` for AVIF decoding and encoding. The default `db3-app`
build includes both features. File storage, ownership and cached reads work
in builds that omit them. Set `Media::image_processor` to supply your own engine.

Configure `Media::with_image_variant_cache` for a disposable disk and prefix.
The default uses each source's recorded disk. `open_image_variant` returns
a reader for HTTP delivery and `render_image` provides the buffered API.
[Shared image contract](../../../../contracts/README.md#preview-private-images) ·
[Shared reconstruction contract](../../../../contracts/README.md#reconstruct-uploaded-images)

## Read spreadsheet pages

`Media::read_rows` reads a window from a private, ready file in an authorized
library. Pass a one-based starting row and a count in `RowsInput`. The result
includes original row numbers, cell text and whether another row follows.
`Media::read_named_rows` also returns the immutable file metadata.

CSV and TSV work in every build. Enable `spreadsheet-xlsx` for Excel workbooks
when building with default features disabled. Set `RowsInput::sheet` to name a
worksheet, or pass `None` to read the first sheet. XLSX values include saved
formula results and numeric date serials. Workbook decoding uses a bounded
temporary file and releases it when the reader finishes.
[Edition guide](../../../../docs/EDITION.md#read-spreadsheet-pages)

Tests in `media/tests/` use actual image codecs, real storage drivers, disposable
MariaDB uniqueness/ownership, cancellation repair and cache regeneration.

## Word document pictures

Run `Media::install` through the application's reviewed migration step before
upgrading readers or deleting Word documents. The additive
`db3_media_document_images` table links parent files to their private
pictures. Keep this table on all hosts, including builds without extraction.

Enable `document-images` to reuse the spreadsheet ZIP and XML readers.
Call `media.document_images(&library, &file.id).await?` only after checking
the caller's access. The first read stages pictures privately on the parent's
disk, then publishes one receipt in a short transaction. Concurrent readers
share the winning IDs. Retirement hides the children with the parent and
deletes their variants and bytes after commit. Failed cleanup can resume
through the existing retirement path. The normal pending-upload repair
procedure covers extraction interrupted before publication.

Only the first body reference to an internal PNG, JPEG, GIF or WebP is used.
Headers, external links and missing entries are ignored. Unsupported types,
entries above 20 MiB and entries beyond the first 20 appear in `skipped`.
Limits include 64 MiB for the archive, 4,096 entries, 1 MiB for relationships,
32 MiB for the body and 256 distinct picture references. Render untrusted
pictures through the configured image processor before displaying them.
