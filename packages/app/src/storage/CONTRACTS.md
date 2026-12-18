# Storage contract review

Reference: TypeScript storage/types.ts, path.ts, Storage.ts, local/S3 drivers,
Storage.test.ts and staged CSV example.

Named disks expose bounded byte reads, true asynchronous stream reads/writes,
stat/exists/delete/copy/move, provider-neutral shallow/deep listings and explicit
public URLs. File keys are normalized relative paths: reject absolute/drive/NUL
and traversal paths; empty is accepted only for root listings. A failed/cancelled
write removes its owned staging object and preserves the last successful target.
Local operations stay rooted; remote providers expose capabilities rather than
pretending to have a local path. Disk registration is stable and unknown names fail.

Rust adaptation: object-safe async disk trait with owned AsyncRead stream and
explicit maximum buffered read/write bytes. Local and memory drivers are real;
provider adapters may implement the same trait. Streaming wrappers must not
buffer complete files. Local publication uses descriptor-relative rename.
Tests belong to storage/tests and use unique temporary directories.
