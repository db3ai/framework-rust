# Storage

`Storage` registers named `Arc<dyn StorageDisk>` instances and one validated
default. `LocalDisk`, `MemoryDisk`, and `S3Disk` implement the same real async
streaming read/write, metadata, copy/move/delete, lazy listing and URL contracts.
A buffered `get()` requires a maximum byte count. `read_to_string()` decodes UTF-8
and consumes a leading BOM. `get_text()` accepts a named encoding and preserves
the UTF-8 BOM. Both apply the same limit. Drop a partially read stream to release
it. Stream writes also receive a maximum and use fixed buffers.
[Read contract](../../../../contracts/README.md#read-stored-bytes-and-text)

Use `Storage::disk_names` for bound instances. To inspect declarations before
opening drivers, parse `DB3_STORAGE_DISKS` with `provided_disks` and pass
their names to `describe_disks` alongside app labels and registered names.
[Disk inventory contract](../../../../contracts/README.md#discover-storage-disks)

`ConfiguredStorage` accepts app declarations and host overrides. Register
an async factory with `register_driver`. Each successful `disk(name).await`
is reused until `set_disk` publishes a replacement. `Media::with_disk_lookup`
uses the same resolver for stored file bindings.
[Provider contract](../../../../contracts/README.md#register-a-custom-storage-provider)

Local files use a cap-std directory capability. Storage resolves portable
paths inside the disk root. Absolute paths, an escaping parent segment and
nonportable names are refused. Local symlinks stay within the captured
directory. File writes use operation-owned random staging files,
flush the completed content, and publish by rooted rename. A local copy keeps
the source's Unix read, write and execute bits, including on replacement. The
copy byte limit applies throughout the stream. Moves retain permissions through
rename. A failed or cancelled
preparation removes only its own unpublished staging object. Listings have
bounded channel backpressure and do not recurse through symlinks.
Use `StorageDisk::local_path` to pass a disk-relative key's absolute path
to a trusted host tool.

For a path saved by an earlier version, `read_stored` and `delete_stored`
address the exact retained key. Use them after authorizing the saved identity.
Managed media uses them for its stored file records.

S3 uses the standard rust-s3 credential/signing client, including configured
compatible endpoints, regions, session credentials, prefixes and path style.
Its AWS credential client uses the same Rustls Ring backend as Reqwest and
SQLx. Enable `s3-storage` when the binary uses an object storage disk.
Uploads use explicitly sequential 8 MiB multipart requests; the library's
adaptive multi-chunk concurrency helper is deliberately not used. At most one
part per upload is buffered, with the protocol's 10,000-part limit. Known
unfinished uploads are aborted on stream failure, overflow, or cancellation.
A multipart completion uses the same bounded acknowledgement reader as copy
operations and requires a complete success document with an ETag.
A cancelled initiation whose server acknowledgement is lost cannot reveal its
upload ID; remote buckets should retain their normal incomplete-upload lifecycle
policy. Remote copy/delete moves are not atomic. Provider errors omit signed
URLs, response bodies and credentials.

Write visibility sets owner-only or public-read file permissions on Unix.
The S3 adapter sends the requested ACL on a single write or at multipart
initiation and supplies the declared MIME type. Parent directory access,
bucket policy and the application's delivery route govern access. A generated
URL reports the configured address.

For a Cloud-provided disk, pass `DB3_STORAGE_DISKS` and the disk name to
`S3Config::from_provided`. The `s3-storage` feature owns this adapter.
S3 listings yield disk-relative paths and fetch each page on demand.
`Entry::size_bytes()` reports an available file size. Local listings leave
the size absent. S3 file entries carry a size and any supplied modification
time. Directory entries omit file metadata.
[Listing contract](../../../../contracts/README.md#list-stored-files)
`StorageDisk::delete` reports presence at HEAD after an acknowledged DELETE,
even for a missing key. A provider refusal returns a storage error.
Given a size bound, `copy` uses the provider's copy operation for eligible
objects and pins the source ETag. Large objects and providers that omit an
ETag use bounded streaming. [Amazon S3 CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html)

Moves require a complete, bounded copy acknowledgement before deleting the
source. An embedded S3 error or an interrupted copy leaves the source intact.

Tests live in `storage/tests/`. Local tests use real temporary files and
capability confinement; S3 tests make real signed requests to a dedicated owned
loopback protocol fixture, including multipart abort and preservation of the last
published file. The shared fixture verifies that configured session credentials
reach the provider. Both checks use synthetic credentials and loopback buckets.
